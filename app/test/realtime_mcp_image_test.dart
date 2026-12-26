import 'dart:async';
import 'dart:convert';

import 'package:flutter_test/flutter_test.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:kiosk_satellite/managers/voice/realtime/gemini_live_backend.dart';
import 'package:kiosk_satellite/managers/voice/realtime/mcp_client.dart';
import 'package:kiosk_satellite/managers/voice/realtime/openai_realtime_backend.dart';
import 'package:kiosk_satellite/managers/voice/realtime/realtime_backend.dart';
import 'package:kiosk_satellite/managers/voice/realtime/realtime_tools.dart';

Future<void> _pump() async {
  for (var i = 0; i < 10; i++) {
    await Future<void>.delayed(Duration.zero);
  }
}

// Wire-format fixtures (not a decoder or live-provider test).
final first = base64Encode([255, 216, 255, 1, 255, 217]);
final second = base64Encode([255, 216, 255, 2, 255, 217]);

Map<String, Object?> image(String data, {String mime = 'image/jpeg'}) => {
  'type': 'image', 'mimeType': mime, 'data': data,
};

class _Socket implements RealtimeSocket {
  final incoming = StreamController<Object?>();
  final sent = <Map<String, Object?>>[];
  @override
  Stream<Object?> get messages => incoming.stream;
  @override
  String? get closeReason => null;
  @override
  void send(String message) =>
      sent.add((jsonDecode(message) as Map).cast<String, Object?>());
  void server(Map<String, Object?> message) =>
      incoming.add(jsonEncode(message));
  @override
  Future<void> close() => incoming.close();
}

class _CaptureServer {
  int calls = 0;
  bool fail = false;
  bool invalid = false;
  bool tooMany = false;
  Completer<void>? gate;

  McpToolbox toolbox() => McpToolbox(McpClient(
    url: Uri.parse('http://127.0.0.1:8788/mcp'),
    client: MockClient((req) async {
      final msg = jsonDecode(req.body) as Map;
      final method = msg['method'];
      if (method == 'notifications/initialized') {
        return http.Response('', 202);
      }
      final n = method == 'tools/call' ? ++calls : 0;
      if (n > 0) await gate?.future;
      final result = switch (method) {
        'tools/list' => {
          'tools': [
            {
              'name': 'capture',
              'description': 'Capture a new frame on request',
              'inputSchema': {'type': 'object', 'properties': {}},
            },
          ],
        },
        'tools/call' => {
          'isError': fail,
          'content': [
            {'type': 'text', 'text': 'New frame'},
            image(invalid ? 'not-base64!' : (n == 1 ? first : second)),
            if (tooMany) for (var i = 0; i < 4; i++) image(first),
          ],
        },
        _ => <String, Object?>{},
      };
      return http.Response(jsonEncode({
        'jsonrpc': '2.0', 'id': msg['id'], 'result': result,
      }), 200, headers: {'content-type': 'application/json'});
    }),
  ));
}

void geminiCall(_Socket socket, String id) => socket.server({
  'toolCall': {
    'functionCalls': [
      {'id': id, 'name': 'capture', 'args': <String, Object?>{}},
    ],
  },
});

List<Map> geminiResponses(_Socket socket) => [
  for (final m in socket.sent)
    if (m['toolResponse'] case final Map response)
      ...[(response['functionResponses'] as List).single as Map],
];

Map imageItem(_Socket socket) => socket.sent.singleWhere(
  (e) => e['type'] == 'conversation.item.create' &&
      (e['item'] as Map)['role'] == 'user' &&
      ((e['item'] as Map)['content'] as List).any(
        (p) => p is Map && p['type'] == 'input_image',
      ),
);

void openAiCall(_Socket socket, String id) {
  socket.server({'type': 'response.created', 'response': {'id': 'r$id'}});
  socket.server({
    'type': 'response.function_call_arguments.done',
    'call_id': id, 'name': 'capture', 'arguments': '{}',
  });
  socket.server({'type': 'response.done', 'response': {'status': 'completed'}});
}

List<Map> outputs(_Socket socket) => [
  for (final m in socket.sent)
    if (m['item'] case final Map item)
      if (item['type'] == 'function_call_output') item,
];

void main() {
  test('MCP returns fresh images per call, with text', () async {
    final server = _CaptureServer();
    final box = server.toolbox();
    await box.list();
    final one = await box.call('capture', {});
    final two = await box.call('capture', {});
    expect(one.text, 'New frame');
    expect(one.images.single.data, first);
    expect(two.images.single.data, second);
    expect(server.calls, 2);
    box.close();
  });

  test('invalid, excessive and failed results do not carry images', () async {
    final server = _CaptureServer()..invalid = true;
    final box = server.toolbox();
    await box.list();
    var result = await box.call('capture', {});
    expect(result.error, isTrue);
    expect(result.images, isEmpty);
    server.invalid = false;
    server.tooMany = true;
    result = await box.call('capture', {});
    expect(result.error, isTrue);
    expect(result.images, isEmpty);
    server.tooMany = false;
    server.fail = true;
    result = await box.call('capture', {});
    expect(result.error, isTrue);
    expect(result.images, isEmpty);
    box.close();
    expect(McpImage.parse(image(first, mime: 'image/svg+xml')), isNull);
    expect(McpImage.parse(image(List.filled(McpImage.maxEncodedLength + 1, 'A').join())), isNull);
  });

  test('Gemini correlates two distinct images and skips a cancelled call', () async {
    final server = _CaptureServer();
    final socket = _Socket();
    final backend = GeminiLiveBackend(
      config: const RealtimeConfig(provider: RealtimeProvider.gemini),
      toolbox: server.toolbox(), connector: (_, _) async => socket,
    );
    final events = backend.events.listen((_) {});
    await backend.start(const RealtimeStart());
    socket.server({'setupComplete': {}});
    geminiCall(socket, 'one');
    await _pump();
    geminiCall(socket, 'two');
    await _pump();
    final responses = geminiResponses(socket);
    expect(responses.map((r) => r['id']), ['one', 'two']);
    for (var i = 0; i < 2; i++) {
      final r = responses[i];
      final inline = ((r['parts'] as List).single as Map)['inlineData'] as Map;
      expect(inline['data'], i == 0 ? first : second);
      expect(inline['mimeType'], 'image/jpeg');
      expect((r['response'] as Map)['images'], [
        {r'$ref': inline['displayName']},
      ]);
    }
    server.gate = Completer<void>();
    geminiCall(socket, 'cancel');
    socket.server({'toolCallCancellation': {'ids': ['cancel']}});
    await _pump();
    server.gate!.complete();
    await _pump();
    expect(geminiResponses(socket), hasLength(2));
    await backend.close();
    await events.cancel();
  });

  test('Gemini gateway/unsupported model fails rather than saying it saw an image', () async {
    final socket = _Socket();
    final backend = GeminiLiveBackend(
      config: const RealtimeConfig(provider: RealtimeProvider.gemini),
      toolbox: _CaptureServer().toolbox(),
      connector: (_, _) async => socket, allowToolImages: false,
    );
    final events = backend.events.listen((_) {});
    await backend.start(const RealtimeStart());
    socket.server({'setupComplete': {}});
    geminiCall(socket, 'one');
    await _pump();
    final response = geminiResponses(socket).single;
    expect(response['parts'], isNull);
    expect((response['response'] as Map)['error'], contains('No image was delivered'));
    await backend.close();
    await events.cancel();
  });

  test('OpenAI waits for acknowledgement before completing the call', () async {
    final socket = _Socket();
    final backend = OpenAiRealtimeBackend(
      config: const RealtimeConfig(provider: RealtimeProvider.openai),
      toolbox: _CaptureServer().toolbox(), connector: (_, _) async => socket,
    );
    final events = backend.events.listen((_) {});
    await backend.start(const RealtimeStart());
    socket.server({'type': 'session.updated'});
    await _pump();
    openAiCall(socket, 'one');
    await _pump();
    final msg = imageItem(socket);
    final item = msg['item'] as Map;
    expect(((item['content'] as List).single as Map)['image_url'],
      'data:image/jpeg;base64,$first');
    expect(outputs(socket), isEmpty);
    expect(socket.sent.where((e) => e['type'] == 'response.create'), isEmpty);
    socket.server({'type': 'conversation.item.added', 'item': {'id': item['id']}});
    await _pump();
    expect(outputs(socket).single['call_id'], 'one');
    expect(socket.sent.last['type'], 'response.create');
    await backend.close();
    await events.cancel();
  });

  test('OpenAI rejection sends error and xAI never sends image', () async {
    for (final provider in [RealtimeProvider.openai, RealtimeProvider.xai]) {
      final socket = _Socket();
      final backend = OpenAiRealtimeBackend(
        config: RealtimeConfig(provider: provider),
        toolbox: _CaptureServer().toolbox(), connector: (_, _) async => socket,
      );
      final events = backend.events.listen((_) {});
      await backend.start(const RealtimeStart());
      socket.server({'type': 'session.updated'});
      await _pump();
      openAiCall(socket, 'one');
      await _pump();
      if (provider == RealtimeProvider.openai) {
        socket.server({
          'type': 'error',
          'error': {'event_id': imageItem(socket)['event_id'], 'code': 'unsupported'},
        });
        await _pump();
      } else {
        expect(socket.sent.any((e) => jsonEncode(e).contains('input_image')), isFalse);
      }
      expect(outputs(socket).single['output'], contains(
        provider == RealtimeProvider.openai ? 'not delivered' : 'No image was delivered',
      ));
      await backend.close();
      await events.cancel();
    }
  });
}
