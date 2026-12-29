# Flutter News Practice WebSocket Server

A zero-dependency pure Dart WebSocket server matching your `News` model schema (`id`, `title`, `description`, `url`, `author`, `image`, `language`, `category`, `source_category`, `published`).

Some sample items intentionally set `author`, `image`, or `language` to `null` so you can practice null-safety in Flutter.

## 1. Run the server

No `pub get` or npm packages needed — just run:

```powershell
dart run server.dart
```

Optional environment variables:

```powershell
$env:PORT=8080; $env:INTERVAL=5; dart run server.dart
```

## 2. WebSocket URLs for Flutter

| Platform | URL |
|---|---|
| Windows / Web / iOS Simulator | `ws://localhost:8080/ws` |
| Android Emulator | `ws://10.0.2.2:8080/ws` |
| Physical phone (same Wi-Fi) | `ws://<YOUR-PC-IP>:8080/ws` |
| Raw mode (bare `News` JSON, no envelope) | `ws://localhost:8080/ws?raw=true` |
| Pre-filtered by category | `ws://localhost:8080/ws?category=technology` |

> Also works without `/ws` (e.g., `ws://localhost:8080`).  
> Quick HTTP checks: `http://localhost:8080/news` and `http://localhost:8080/health`.

## 3. Server → Client Messages

On connect (default mode):

```json
{
  "type": "welcome",
  "message": "Connected to Flutter News Practice WebSocket Server",
  "clientId": "client-1",
  "connectedClients": 1,
  "totalArticles": 5,
  "activeFilter": null
}
```

Initial feed:

```json
{
  "type": "news_list",
  "data": [
    {
      "id": "news-001",
      "title": "Flutter 4.0 Improves Rendering Performance on Mobile",
      "description": "...",
      "url": "https://example.com/news/flutter-4-performance",
      "author": "Amina Rahman",
      "image": "https://picsum.photos/seed/flutter-news/800/450",
      "language": "en",
      "category": ["technology", "mobile"],
      "source_category": ["tech", "software"],
      "published": "2026-12-28T10:15:00Z"
    }
  ]
}
```

Auto-pushed breaking news (every 8 seconds by default):

```json
{
  "type": "news",
  "data": { ...News JSON... }
}
```

## 4. Client → Server Commands (Optional)

Send JSON text messages to practice two-way communication:

| Command | Payload |
|---|---|
| Ping | `{"type": "ping"}` |
| Fetch all again | `{"type": "get_all"}` |
| Filter by category | `{"type": "filter", "category": "technology"}` (`"all"` to clear) |
| Pause live push | `{"type": "pause"}` |
| Resume live push | `{"type": "resume"}` |
| Publish your own article | `{"type": "publish", "data": { ...News JSON... }}` |

## 5. Flutter Example (`web_socket_channel`)

Add `web_socket_channel` to your Flutter app's `pubspec.yaml`, then:

```dart
import 'dart:convert';
import 'package:web_socket_channel/web_socket_channel.dart';

class NewsSocketService {
  late final WebSocketChannel _channel;

  Stream<List<News>> connect(String url) {
    final articles = <News>[];
    _channel = WebSocketChannel.connect(Uri.parse(url));

    return _channel.stream.map((event) {
      final json = jsonDecode(event as String) as Map<String, dynamic>;
      final type = json['type'];

      if (type == 'news_list') {
        final list = (json['data'] as List)
            .map((e) => News.fromJson(e as Map<String, dynamic>))
            .toList();
        articles
          ..clear()
          ..addAll(list);
      } else if (type == 'news') {
        final item = News.fromJson(json['data'] as Map<String, dynamic>);
        articles.removeWhere((a) => a.id == item.id);
        articles.insert(0, item);
      } else if (type == 'delete') {
        final id = json['id']?.toString();
        articles.removeWhere((a) => a.id == id);
      }

      return List<News>.unmodifiable(articles);
    });
  }

  void filterByCategory(String category) {
    _channel.sink.add(jsonEncode({'type': 'filter', 'category': category}));
  }

  void dispose() => _channel.sink.close();
}
```

## 6. Test Without Flutter

In a second terminal while `server.dart` is running:

```powershell
dart run test_client.dart
```
