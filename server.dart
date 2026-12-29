import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

/// Practice WebSocket server for a Flutter News app.
///
/// Zero external dependencies — run with:
///   dart run server.dart
///
/// Optional environment variables:
///   PORT     (default: 8080)
class ClientSession {
  ClientSession({
    required this.id,
    required this.socket,
    this.subscribed = true,
    this.categoryFilter,
    this.rawMode = false,
  });

  final String id;
  final WebSocket socket;
  bool subscribed;
  String? categoryFilter;

  /// When true (`?raw=true`), sends bare News JSON objects on new articles
  /// instead of `{ "type": "news", "data": ... }` envelopes.
  final bool rawMode;

  void sendJson(Object payload) {
    if (socket.readyState == WebSocket.open) {
      socket.add(jsonEncode(payload));
    }
  }
}

final List<Map<String, dynamic>> _newsStore = [
  {
    'id': 'news-001',
    'title': 'Flutter 4.0 Improves Rendering Performance on Mobile',
    'description':
        'The latest Flutter update brings smoother animations, faster shader compilation, and reduced memory usage across Android and iOS devices.',
    'url': 'https://example.com/news/flutter-4-performance',
    'author': 'Amina Rahman',
    'image': 'https://picsum.photos/seed/flutter-news/800/450',
    'language': 'en',
    'category': ['technology', 'mobile'],
    'source_category': ['tech', 'software'],
    'published': '2026-12-28T10:15:00Z',
  },
  {
    'id': 'news-002',
    'title': 'Global Renewable Energy Capacity Hits New Record',
    'description':
        'Solar and wind installations surpassed previous forecasts this year as battery storage costs continued to decline worldwide.',
    'url': 'https://example.com/news/renewable-energy-record',
    'author': 'Daniel Brooks',
    'image': 'https://picsum.photos/seed/energy-news/800/450',
    'language': 'en',
    'category': ['science', 'environment'],
    'source_category': ['world', 'climate'],
    'published': '2026-12-28T09:40:00Z',
  },
  {
    'id': 'news-003',
    'title': 'Champions League Quarterfinals Draw Announced',
    'description':
        'Several heavyweight matchups were confirmed in today\'s draw, setting up a thrilling week of European football next month.',
    'url': 'https://example.com/news/champions-league-draw',
    'author': null,
    'image': 'https://picsum.photos/seed/sports-news/800/450',
    'language': 'en',
    'category': ['sports', 'football'],
    'source_category': ['sports'],
    'published': '2026-12-28T08:30:00Z',
  },
  {
    'id': 'news-004',
    'title': 'Local Startups Adopt AI Assistants for Customer Support',
    'description':
        'Small e-commerce teams report faster response times and higher satisfaction after integrating lightweight chat automation.',
    'url': 'https://example.com/news/startups-ai-support',
    'author': 'Nadia Karim',
    'image': null,
    'language': 'en',
    'category': ['business', 'technology'],
    'source_category': ['business', 'startups'],
    'published': '2026-12-28T07:55:00Z',
  },
  {
    'id': 'news-005',
    'title': 'Night Sky Guide: Best Meteor Showers to Watch This Season',
    'description':
        'Astronomers share the peak dates, viewing directions, and camera settings needed to catch bright meteors away from city lights.',
    'url': 'https://example.com/news/meteor-shower-guide',
    'author': 'Tariq Hasan',
    'image': 'https://picsum.photos/seed/space-news/800/450',
    'language': null,
    'category': ['science', 'space'],
    'source_category': ['science'],
    'published': '2026-12-28T06:20:00Z',
  },
];

final Set<ClientSession> _clients = {};
final Set<String> _currentsIds = {};
final List<Map<String, dynamic>> _adminArticles = [];
final Random _random = Random();
int _clientCounter = 0;
int _newsCounter = _newsStore.length;

// Currents API configuration & persisted quota state (key is never exposed).
final Map<String, String> _envConfig = {};
String _currentsApiKey = '';
int _currentsDailyLimit = 240; // Safety buffer under 250/day
int _currentsIntervalSeconds = 360; // 24h / 240 = 6 minutes
int _currentsPageSize = 200; // Request max results per call
String _currentsLanguage = 'en';

String _quotaDateUtc = '';
int _requestsUsedToday = 0;
DateTime? _lastFetchAt;
bool _isFetching = false;

File get _stateFile => File.fromUri(Platform.script.resolve('.currents_state.json'));

Future<void> main() async {
  await _loadEnvFile();
  final port = int.tryParse(_readConfig('PORT') ?? '') ?? 8080;

  _currentsApiKey = (_readConfig('CURRENTSAPI_NEWS_KEY') ?? '').trim();
  _currentsDailyLimit =
      (int.tryParse(_readConfig('CURRENTS_DAILY_LIMIT') ?? '') ?? 240)
          .clamp(1, 250);
  _currentsIntervalSeconds =
      (int.tryParse(_readConfig('CURRENTS_INTERVAL_SECONDS') ?? '') ??
              (86400 ~/ _currentsDailyLimit))
          .clamp(60, 86400);
  _currentsPageSize =
      (int.tryParse(_readConfig('CURRENTS_PAGE_SIZE') ?? '') ?? 200)
          .clamp(1, 200);
  _currentsLanguage = (_readConfig('CURRENTS_LANGUAGE') ?? 'en').trim();

  await _loadState();

  final server = await HttpServer.bind(InternetAddress.anyIPv4, port);
  print('=================================================');
  print('  Flutter News Practice WebSocket Server');
  print('=================================================');
  print('  Visual Site   : http://localhost:$port');
  print('  WebSocket URL : ws://localhost:$port/ws');
  print('  Also works on : ws://localhost:$port');
  print('  Raw mode URL  : ws://localhost:$port/ws?raw=true');
  print('  Android Emu   : ws://10.0.2.2:$port/ws');
  print('  REST API      : http://localhost:$port/news (GET / POST / DELETE)');
  print('  Health check  : http://localhost:$port/health');
  if (_currentsApiKey.isNotEmpty) {
    print(
      '  Currents API  : ENABLED (key loaded securely from env/.env)',
    );
    print(
      '  Daily budget  : $_requestsUsedToday/$_currentsDailyLimit used '
      '(every ${_currentsIntervalSeconds}s, page_size=$_currentsPageSize)',
    );
  } else {
    print('  Currents API  : DISABLED (no CURRENTSAPI_NEWS_KEY found)');
  }
  print('-------------------------------------------------');
  print('  Press Ctrl+C to stop.');
  print('');

  Timer? syncTimer;
  if (_currentsApiKey.isNotEmpty) {
    // Only fetch immediately if we haven't fetched within the current interval.
    final now = DateTime.now().toUtc();
    final elapsed = _lastFetchAt == null
        ? _currentsIntervalSeconds + 1
        : now.difference(_lastFetchAt!).inSeconds;
    if (elapsed >= _currentsIntervalSeconds) {
      unawaited(_fetchCurrentsNews(reason: 'startup'));
    } else {
      final waitLeft = _currentsIntervalSeconds - elapsed;
      print(
        '[Currents] Using cached articles (${_newsStore.length}). '
        'Next fetch in ${waitLeft}s.',
      );
    }

    syncTimer = Timer.periodic(
      Duration(seconds: _currentsIntervalSeconds),
      (_) => unawaited(_fetchCurrentsNews(reason: 'scheduled')),
    );
  }

  // Clean shutdown on Ctrl+C.
  ProcessSignal.sigint.watch().listen((_) async {
    print('\nShutting down...');
    syncTimer?.cancel();
    await _saveState();
    for (final client in _clients.toList()) {
      await client.socket.close(WebSocketStatus.goingAway, 'Server stopping');
    }
    await server.close(force: true);
    exit(0);
  });

  await for (final request in server) {
    unawaited(_handleRequest(request));
  }
}

Future<void> _handleRequest(HttpRequest request) async {
  final path = request.uri.path;

  // Accept WebSocket upgrades on `/` or `/ws`.
  if (WebSocketTransformer.isUpgradeRequest(request) &&
      (path == '/' || path == '/ws')) {
    final socket = await WebSocketTransformer.upgrade(request);
    final rawMode = request.uri.queryParameters['raw'] == 'true';
    final initialCategory = request.uri.queryParameters['category'];
    _handleWebSocket(socket, rawMode: rawMode, initialCategory: initialCategory);
    return;
  }

  // CORS headers for browser & Flutter web testing.
  request.response.headers
    ..set('Access-Control-Allow-Origin', '*')
    ..set('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS')
    ..set('Access-Control-Allow-Headers', 'Content-Type');

  if (request.method == 'OPTIONS') {
    request.response.statusCode = HttpStatus.noContent;
    await request.response.close();
    return;
  }

  // Serve the visual publisher website on GET /.
  if (request.method == 'GET' && (path == '/' || path == '/index.html')) {
    final file = File.fromUri(Platform.script.resolve('index.html'));
    if (await file.exists()) {
      request.response.headers.contentType = ContentType.html;
      await request.response.addStream(file.openRead());
      await request.response.close();
      return;
    }
  }

  request.response.headers.contentType = ContentType.json;

  if (path == '/health') {
    _resetQuotaIfNewDay();
    request.response.write(jsonEncode({
      'status': 'ok',
      'connectedClients': _clients.length,
      'totalArticles': _newsStore.length,
      'currentsApi': {
        'enabled': _currentsApiKey.isNotEmpty,
        'dateUtc': _quotaDateUtc,
        'requestsUsed': _requestsUsedToday,
        'dailyLimit': _currentsDailyLimit,
        'remaining': (_currentsDailyLimit - _requestsUsedToday).clamp(0, _currentsDailyLimit),
        'intervalSeconds': _currentsIntervalSeconds,
        'pageSize': _currentsPageSize,
        'lastFetchAt': _lastFetchAt?.toIso8601String(),
      },
      'timestamp': DateTime.now().toUtc().toIso8601String(),
    }));
  } else if (path == '/news' && request.method == 'GET') {
    request.response.write(jsonEncode(_newsStore));
  } else if (path == '/news' && request.method == 'POST') {
    try {
      final body = await utf8.decoder.bind(request).join();
      final decoded = jsonDecode(body);
      if (decoded is! Map<String, dynamic>) {
        throw const FormatException('Expected a JSON object matching News.');
      }
      final article = _normalizeNews(decoded);
      await _addAdminArticle(article);
      _broadcastNews(article, source: 'admin');
      print('[POST] Broadcasted ${article['id']}: ${article['title']}');
      request.response.statusCode = HttpStatus.created;
      request.response.write(jsonEncode({
        'status': 'published',
        'broadcastTo': _clients.length,
        'data': article,
      }));
    } catch (e) {
      request.response.statusCode = HttpStatus.badRequest;
      request.response.write(jsonEncode({'error': 'Invalid JSON: $e'}));
    }
  } else if (path.startsWith('/news/') && request.method == 'DELETE') {
    final id = Uri.decodeComponent(path.substring('/news/'.length));
    if (_currentsIds.contains(id)) {
      request.response.statusCode = HttpStatus.forbidden;
      request.response.write(jsonEncode({
        'error': 'Currents API articles cannot be deleted. Only admin-posted news can be deleted.',
      }));
    } else {
      final removed = await _deleteNewsById(id);
      if (removed) {
        print('[DELETE] Removed admin article $id');
        request.response.write(jsonEncode({
          'status': 'deleted',
          'id': id,
          'broadcastTo': _clients.length,
        }));
      } else {
        request.response.statusCode = HttpStatus.notFound;
        request.response.write(jsonEncode({'error': 'Article "$id" not found.'}));
      }
    }
  } else {
    request.response.statusCode = HttpStatus.ok;
    request.response.write(jsonEncode({
      'name': 'Flutter News Practice WebSocket Server',
      'dashboard': '/',
      'websocket': '/ws',
      'rawMode': '/ws?raw=true',
      'filterExample': '/ws?category=technology',
      'endpoints': [
        'GET /',
        'WS /ws',
        'GET /news',
        'POST /news',
        'DELETE /news/:id',
        'GET /health',
      ],
      'commands': ['ping', 'get_all', 'filter', 'publish', 'delete'],
    }));
  }

  await request.response.close();
}

void _handleWebSocket(
  WebSocket socket, {
  required bool rawMode,
  String? initialCategory,
}) {
  _clientCounter++;
  final session = ClientSession(
    id: 'client-$_clientCounter',
    socket: socket,
    rawMode: rawMode,
    categoryFilter: _normalizeCategory(initialCategory),
  );
  _clients.add(session);

  print(
    '[+] ${session.id} connected '
    '(raw=${session.rawMode}, filter=${session.categoryFilter ?? "all"}, '
    'active=${_clients.length})',
  );

  // Send welcome & initial news snapshot.
  if (session.rawMode) {
    final items = _filterNews(session.categoryFilter);
    for (final item in items) {
      session.sendJson(item);
    }
  } else {
    session.sendJson({
      'type': 'welcome',
      'message': 'Connected to Flutter News Practice WebSocket Server',
      'clientId': session.id,
      'connectedClients': _clients.length,
      'totalArticles': _newsStore.length,
      'activeFilter': session.categoryFilter,
    });
    session.sendJson({
      'type': 'news_list',
      'data': _filterNews(session.categoryFilter),
      'currentsIds': _currentsIds.toList(),
    });
  }

  socket.listen(
    (dynamic message) => _handleClientMessage(session, message),
    onDone: () {
      _clients.remove(session);
      print('[-] ${session.id} disconnected (active=${_clients.length})');
    },
    onError: (Object error) {
      _clients.remove(session);
      print('[!] ${session.id} error: $error');
    },
    cancelOnError: true,
  );
}

void _handleClientMessage(ClientSession session, dynamic rawMessage) {
  if (rawMessage is! String) {
    session.sendJson({
      'type': 'error',
      'message': 'Only JSON text messages are supported.',
    });
    return;
  }

  Map<String, dynamic> payload;
  try {
    final decoded = jsonDecode(rawMessage);
    if (decoded is! Map<String, dynamic>) {
      throw const FormatException('Expected a JSON object');
    }
    payload = decoded;
  } catch (e) {
    session.sendJson({
      'type': 'error',
      'message': 'Invalid JSON: $e',
    });
    return;
  }

  final type = (payload['type'] as String? ?? '').toLowerCase();
  print('[>] ${session.id} sent command: $type');

  switch (type) {
    case 'ping':
      session.sendJson({
        'type': 'pong',
        'timestamp': DateTime.now().toUtc().toIso8601String(),
      });
      break;

    case 'get_all':
      final filtered = _filterNews(session.categoryFilter);
      if (session.rawMode) {
        for (final item in filtered) {
          session.sendJson(item);
        }
      } else {
        session.sendJson({
          'type': 'news_list',
          'filter': session.categoryFilter,
          'data': filtered,
          'currentsIds': _currentsIds.toList(),
        });
      }
      break;

    case 'filter':
      session.categoryFilter = _normalizeCategory(payload['category'] as String?);
      session.sendJson({
        'type': 'news_list',
        'filter': session.categoryFilter,
        'data': _filterNews(session.categoryFilter),
        'currentsIds': _currentsIds.toList(),
      });
      break;

    case 'pause':
    case 'unsubscribe':
      session.subscribed = false;
      session.sendJson({
        'type': 'status',
        'subscribed': false,
        'message': 'Live news updates paused.',
      });
      break;

    case 'resume':
    case 'subscribe':
      session.subscribed = true;
      session.sendJson({
        'type': 'status',
        'subscribed': true,
        'message': 'Live news updates resumed.',
      });
      break;

    case 'publish':
      final data = payload['data'];
      if (data is! Map<String, dynamic>) {
        session.sendJson({
          'type': 'error',
          'message': 'publish requires a "data" object matching the News schema.',
        });
        return;
      }
      final article = _normalizeNews(data);
      unawaited(_addAdminArticle(article).then((_) {
        _broadcastNews(article, source: 'admin');
      }));
      break;

    case 'delete':
      final id = (payload['id'] as String? ?? '').trim();
      if (id.isEmpty) {
        session.sendJson({
          'type': 'error',
          'message': 'delete requires an "id" string.',
        });
        return;
      }
      if (_currentsIds.contains(id)) {
        session.sendJson({
          'type': 'error',
          'message':
              'Currents API articles cannot be deleted. Only admin-posted news can be deleted.',
        });
        return;
      }
      unawaited(_deleteNewsById(id).then((removed) {
        if (!removed) {
          session.sendJson({
            'type': 'error',
            'message': 'Article "$id" not found.',
          });
        } else {
          print('[DEL] ${session.id} deleted admin article $id');
        }
      }));
      break;

    default:
      session.sendJson({
        'type': 'error',
        'message':
            'Unknown command "$type". Try: ping, get_all, filter, publish, delete.',
      });
  }
}

void _broadcastNews(Map<String, dynamic> article, {required String source}) {
  for (final client in _clients.toList()) {
    if (!client.subscribed) continue;
    if (!_matchesCategory(article, client.categoryFilter)) continue;

    if (client.rawMode) {
      client.sendJson(article);
    } else {
      client.sendJson({
        'type': 'news',
        'source': source,
        'data': article,
      });
    }
  }
}

Future<void> _addAdminArticle(Map<String, dynamic> article) async {
  final id = article['id']?.toString() ?? '';
  _currentsIds.remove(id);
  _adminArticles.removeWhere((item) => item['id'] == id);
  _adminArticles.insert(0, article);
  _newsStore.removeWhere((item) => item['id'] == id);
  _newsStore.insert(0, article);
  _trimStore();
  await _saveState();
}

Future<bool> _deleteNewsById(String id) async {
  if (_currentsIds.contains(id)) return false;
  final beforeStore = _newsStore.length;
  final beforeAdmin = _adminArticles.length;
  _newsStore.removeWhere((item) => item['id'] == id);
  _adminArticles.removeWhere((item) => item['id'] == id);
  if (_newsStore.length == beforeStore && _adminArticles.length == beforeAdmin) {
    return false;
  }
  await _saveState();
  print(
    '[Cache] Updated after delete "$id" '
    '(total=${_newsStore.length}, admin=${_adminArticles.length})',
  );

  for (final client in _clients.toList()) {
    if (!client.rawMode) {
      client.sendJson({
        'type': 'delete',
        'id': id,
      });
      client.sendJson({
        'type': 'news_list',
        'filter': client.categoryFilter,
        'data': _filterNews(client.categoryFilter),
        'currentsIds': _currentsIds.toList(),
      });
    }
  }
  return true;
}

void _trimStore() {
  // Always keep every admin-posted article; cap only Currents API cache at 200.
  final currentsItems =
      _newsStore.where((item) => _currentsIds.contains(item['id']?.toString())).toList();
  if (currentsItems.length > 200) {
    final idsToDrop = currentsItems
        .sublist(200)
        .map((item) => item['id']?.toString() ?? '')
        .toSet();
    _newsStore.removeWhere((item) => idsToDrop.contains(item['id']?.toString()));
    _currentsIds.removeAll(idsToDrop);
  }
}

String? _cleanNullableString(dynamic value) {
  if (value == null) return null;
  final text = value.toString().trim();
  if (text.isEmpty || text.toLowerCase() == 'none' || text.toLowerCase() == 'null') {
    return null;
  }
  return text;
}

Future<void> _loadEnvFile() async {
  final envFile = File.fromUri(Platform.script.resolve('.env'));
  if (!await envFile.exists()) return;

  final lines = await envFile.readAsLines();
  for (final rawLine in lines) {
    final line = rawLine.trim();
    if (line.isEmpty || line.startsWith('#')) continue;
    final idx = line.indexOf('=');
    if (idx <= 0) continue;
    final key = line.substring(0, idx).trim();
    var value = line.substring(idx + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) ||
        (value.startsWith("'") && value.endsWith("'"))) {
      if (value.length >= 2) {
        value = value.substring(1, value.length - 1);
      }
    }
    _envConfig[key] = value;
  }
}

String? _readConfig(String key) {
  final fromEnv = Platform.environment[key];
  if (fromEnv != null && fromEnv.trim().isNotEmpty) return fromEnv;
  return _envConfig[key];
}

String _todayUtc() => DateTime.now().toUtc().toIso8601String().substring(0, 10);

void _resetQuotaIfNewDay() {
  final today = _todayUtc();
  if (_quotaDateUtc != today) {
    _quotaDateUtc = today;
    _requestsUsedToday = 0;
  }
}

Future<void> _loadState() async {
  _quotaDateUtc = _todayUtc();
  try {
    if (!await _stateFile.exists()) return;
    final decoded = jsonDecode(await _stateFile.readAsString());
    if (decoded is! Map<String, dynamic>) return;

    final savedDate = decoded['dateUtc']?.toString() ?? '';
    if (savedDate == _todayUtc()) {
      _requestsUsedToday = (decoded['requestsUsed'] as num?)?.toInt() ?? 0;
    } else {
      _requestsUsedToday = 0;
    }

    final lastFetchStr = decoded['lastFetchAt']?.toString();
    if (lastFetchStr != null && lastFetchStr.isNotEmpty) {
      _lastFetchAt = DateTime.tryParse(lastFetchStr)?.toUtc();
    }

    final cachedCurrentsIds = decoded['currentsIds'];
    if (cachedCurrentsIds is List) {
      _currentsIds
        ..clear()
        ..addAll(cachedCurrentsIds.map((e) => e.toString()));
    }

    final cachedAdmin = decoded['adminArticles'];
    if (cachedAdmin is List) {
      _adminArticles
        ..clear()
        ..addAll(cachedAdmin
            .whereType<Map>()
            .map((e) => Map<String, dynamic>.from(e)));
    }

    final cachedArticles = decoded['articles'];
    if (cachedArticles is List) {
      _newsStore
        ..clear()
        ..addAll(cachedArticles
            .whereType<Map>()
            .map((e) => Map<String, dynamic>.from(e)));

      // Ensure cached admin-posted news is always present in _newsStore.
      final adminIds = _adminArticles.map((a) => a['id']?.toString() ?? '').toSet();
      final presentIds = _newsStore.map((a) => a['id']?.toString() ?? '').toSet();
      for (final adminItem in _adminArticles.reversed) {
        final adminId = adminItem['id']?.toString() ?? '';
        if (!presentIds.contains(adminId)) {
          _newsStore.insert(0, adminItem);
          presentIds.add(adminId);
        }
      }

      // Backfill _currentsIds for articles cached before currentsIds tracking
      // was added: any cached non-admin, non-dummy article came from Currents API.
      for (final item in _newsStore) {
        final id = item['id']?.toString() ?? '';
        final url = item['url']?.toString() ?? '';
        if (id.isEmpty || adminIds.contains(id)) continue;
        final isDummySample =
            id.startsWith('news-00') && url.startsWith('https://example.com/');
        if (!isDummySample) {
          _currentsIds.add(id);
        }
      }

      _trimStore();
    }
  } catch (e) {
    print('[Currents] Could not load cache state: $e');
  }
}

Future<void> _saveChain = Future<void>.value();

Future<void> _saveState() {
  _saveChain = _saveChain.then((_) async {
    try {
      final payload = jsonEncode({
        'dateUtc': _quotaDateUtc,
        'requestsUsed': _requestsUsedToday,
        'lastFetchAt': _lastFetchAt?.toIso8601String(),
        'currentsIds': _currentsIds.toList(),
        'adminArticles': _adminArticles,
        'articles': _newsStore,
      });
      final tmpFile = File('${_stateFile.path}.tmp');
      await tmpFile.writeAsString(payload, flush: true);
      if (await _stateFile.exists()) {
        await _stateFile.delete();
      }
      await tmpFile.rename(_stateFile.path);
    } catch (e) {
      try {
        await _stateFile.writeAsString(jsonEncode({
          'dateUtc': _quotaDateUtc,
          'requestsUsed': _requestsUsedToday,
          'lastFetchAt': _lastFetchAt?.toIso8601String(),
          'currentsIds': _currentsIds.toList(),
          'adminArticles': _adminArticles,
          'articles': _newsStore,
        }), flush: true);
      } catch (inner) {
        print('[Currents] Could not save cache state: $inner');
      }
    }
  });
  return _saveChain;
}

Future<void> _fetchCurrentsNews({required String reason}) async {
  if (_currentsApiKey.isEmpty || _isFetching) return;
  _resetQuotaIfNewDay();

  if (_requestsUsedToday >= _currentsDailyLimit) {
    print(
      '[Currents] Daily safety cap reached '
      '($_requestsUsedToday/$_currentsDailyLimit). Waiting for next UTC day.',
    );
    return;
  }

  _isFetching = true;
  final client = HttpClient();
  try {
    final params = <String, String>{
      'page_size': _currentsPageSize.toString(),
    };
    if (_currentsLanguage.isNotEmpty) {
      params['language'] = _currentsLanguage;
    }

    final uri = Uri.https('api.currentsapi.services', '/v1/latest-news', params);
    final req = await client.getUrl(uri).timeout(const Duration(seconds: 20));
    req.headers.set('Authorization', 'Bearer $_currentsApiKey');
    req.headers.set('Accept', 'application/json');

    final res = await req.close().timeout(const Duration(seconds: 20));
    _requestsUsedToday++;
    _lastFetchAt = DateTime.now().toUtc();

    final body = await utf8.decoder.bind(res).join();
    if (res.statusCode != HttpStatus.ok) {
      print(
        '[Currents] HTTP ${res.statusCode} ($reason) '
        '— budget $_requestsUsedToday/$_currentsDailyLimit',
      );
      await _saveState();
      return;
    }

    final decoded = jsonDecode(body);
    final rawList = (decoded is Map<String, dynamic> ? decoded['news'] : null);
    if (rawList is! List) {
      print('[Currents] Unexpected response format.');
      await _saveState();
      return;
    }

    final existingIds = _newsStore.map((a) => a['id']?.toString() ?? '').toSet();
    final existingUrls = _newsStore.map((a) => a['url']?.toString() ?? '').toSet();

    final newlyAdded = <Map<String, dynamic>>[];
    for (final item in rawList) {
      if (item is! Map) continue;
      final map = Map<String, dynamic>.from(item);
      final normalized = _normalizeNews({
        'id': map['id'],
        'title': map['title'],
        'description': map['description'],
        'url': map['url'],
        'author': _cleanNullableString(map['author']),
        'image': _cleanNullableString(map['image']),
        'language': _cleanNullableString(map['language']),
        'category': map['category'],
        'source_category': map['source_category'] ?? map['sourceCategory'] ?? const [],
        'published': map['published'],
      });

      final id = normalized['id'].toString();
      final url = normalized['url'].toString();
      if (existingIds.contains(id) || (url.isNotEmpty && existingUrls.contains(url))) {
        continue;
      }
      existingIds.add(id);
      existingUrls.add(url);
      _currentsIds.add(id);
      newlyAdded.add(normalized);
    }

    if (newlyAdded.isNotEmpty) {
      // Remove hardcoded sample items the first time real news arrives,
      // while preserving any admin-posted articles.
      _newsStore.removeWhere((a) =>
          !_adminArticles.any((adm) => adm['id'] == a['id']) &&
          (a['id']?.toString() ?? '').startsWith('news-00') &&
          (a['url']?.toString() ?? '').startsWith('https://example.com/'));

      _newsStore.insertAll(0, newlyAdded);
      _trimStore();
    }

    await _saveState();

    print(
      '[Currents] Fetched ${rawList.length} ($reason), '
      'added ${newlyAdded.length} new, total ${_newsStore.length} '
      '— budget $_requestsUsedToday/$_currentsDailyLimit',
    );

    // Broadcast only genuinely new articles (oldest of the new batch first so
    // the newest article lands at the top in client feeds).
    for (final article in newlyAdded.reversed) {
      _broadcastNews(article, source: 'currents');
    }
  } catch (e) {
    print('[Currents] Fetch failed ($reason): $e');
  } finally {
    client.close(force: true);
    _isFetching = false;
  }
}

Map<String, dynamic> _normalizeNews(Map<String, dynamic> input) {
  _newsCounter++;
  final id = (input['id'] as String?)?.trim();
  final sourceCategory = input['source_category'] ?? input['sourceCategory'];

  return {
    'id': (id == null || id.isEmpty)
        ? 'news-${_newsCounter.toString().padLeft(3, '0')}'
        : id,
    'title': input['title']?.toString() ?? 'Untitled News',
    'description': input['description']?.toString() ?? '',
    'url': input['url']?.toString() ?? 'https://example.com/news/${_random.nextInt(9999)}',
    'author': input['author']?.toString(),
    'image': input['image']?.toString(),
    'language': input['language']?.toString(),
    'category': _toStringList(input['category']),
    'source_category': _toStringList(sourceCategory),
    'published': (input['published'] as String?)?.isNotEmpty == true
        ? input['published']
        : DateTime.now().toUtc().toIso8601String(),
  };
}

List<String> _toStringList(dynamic value) {
  if (value is List) {
    return value.map((e) => e.toString()).toList();
  }
  return <String>[];
}

String? _normalizeCategory(String? category) {
  if (category == null) return null;
  final trimmed = category.trim().toLowerCase();
  if (trimmed.isEmpty || trimmed == 'all') return null;
  return trimmed;
}

List<Map<String, dynamic>> _filterNews(String? category) {
  if (category == null) return List<Map<String, dynamic>>.from(_newsStore);
  return _newsStore.where((item) => _matchesCategory(item, category)).toList();
}

bool _matchesCategory(Map<String, dynamic> article, String? filter) {
  if (filter == null) return true;
  final categories = (article['category'] as List? ?? const [])
      .map((e) => e.toString().toLowerCase());
  final sourceCategories = (article['source_category'] as List? ?? const [])
      .map((e) => e.toString().toLowerCase());
  return categories.contains(filter) || sourceCategories.contains(filter);
}
