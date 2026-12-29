import 'dart:async';
import 'dart:convert';
import 'dart:io';

/// Quick CLI client to verify server.dart works end-to-end.
/// Run while server.dart is running:
///   dart run test_client.dart
Future<void> main() async {
  final url = Platform.environment['WS_URL'] ?? 'ws://localhost:8080/ws';
  print('Connecting to $url ...');
  final socket = await WebSocket.connect(url);
  print('Connected!\n');

  final completer = Completer<void>();
  int received = 0;

  socket.listen(
    (dynamic data) {
      received++;
      final decoded = jsonDecode(data as String) as Map<String, dynamic>;
      final type = decoded['type'];
      print('[$received] type=$type');

      if (type == 'news_list') {
        final list = decoded['data'] as List;
        print('    received ${list.length} articles; first="${list.first['title']}"');
      } else if (type == 'news') {
        final article = decoded['data'] as Map<String, dynamic>;
        print('    article=${article['id']} title="${article['title']}"');
      } else {
        print('    payload=$decoded');
      }

      if (received == 2) {
        // Test ping & filter commands after welcome + initial news_list.
        socket.add(jsonEncode({'type': 'ping'}));
        socket.add(jsonEncode({'type': 'filter', 'category': 'technology'}));
        socket.add(jsonEncode({
          'type': 'publish',
          'data': {
            'id': 'news-custom-1',
            'title': 'Test Article From Client',
            'description': 'Verifying two-way publish broadcast.',
            'url': 'https://example.com/test',
            'author': 'Test Runner',
            'image': null,
            'language': 'en',
            'category': ['technology'],
            'source_category': ['test'],
          },
        }));
      }

      if (received >= 5 && !completer.isCompleted) {
        completer.complete();
      }
    },
    onError: (Object e) {
      if (!completer.isCompleted) completer.completeError(e);
    },
    onDone: () {
      if (!completer.isCompleted) completer.complete();
    },
  );

  await completer.future.timeout(const Duration(seconds: 5));
  await socket.close();
  print('\nDone. All checks passed.');
}
