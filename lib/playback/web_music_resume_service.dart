import 'dart:async';

import 'package:flutter/foundation.dart' show debugPrint;
import 'package:playback_core/playback_core.dart';

import '../auth/repositories/session_repository.dart';
import '../data/models/aggregated_item.dart';
import 'last_playback_session_store.dart';
import 'media_browse_service.dart';

/// MaxMusic web: remember the current song and how far through it the
/// listener got, so reloading the website brings the track back paused at
/// the saved position instead of losing it.
///
/// On mobile/desktop the audio handler persists the queue (see
/// MoonfinAudioHandler._persistSession), but that handler never starts on
/// web, so nothing was saved there and a reload lost the song entirely.
/// This service does the same persistence on web and, once the signed-in
/// session is back after a reload, reloads the queue paused at the saved
/// position. Browsers block autoplay after a reload, so the listener
/// presses play to continue from where they left off.
class WebMusicResumeService {
  WebMusicResumeService({
    required PlaybackManager manager,
    required SessionRepository session,
    required MediaBrowseService browse,
    required LastPlaybackSessionStore store,
  })  : _manager = manager,
        _session = session,
        _browse = browse,
        _store = store;

  final PlaybackManager _manager;
  final SessionRepository _session;
  final MediaBrowseService _browse;
  final LastPlaybackSessionStore _store;

  final List<StreamSubscription<dynamic>> _subs = [];
  Timer? _restorePoll;
  DateTime? _lastPersist;
  int? _lastPersistedPositionMs;
  bool _restoreDone = false;
  bool _restoring = false;
  bool _hadItem = false;

  /// Positions shorter than this are treated as "just started" and are not
  /// restored; the track simply starts from the beginning next time.
  static const _minRestorePosition = Duration(seconds: 5);

  /// Within this much of the end the song counts as finished.
  static const _endGrace = Duration(seconds: 5);

  void start() {
    final state = _manager.state;
    final queue = _manager.queueService;
    _subs.addAll([
      state.positionStream.listen((_) => _maybePersist()),
      // Pause/seek are the moments a reload is most likely to follow, so
      // save immediately instead of waiting for the throttle.
      state.playingStream.listen((playing) {
        if (!playing) _persist();
      }),
      queue.queueChangedStream.listen((_) => _onQueueChanged()),
      _session.stateStream.listen((_) => unawaited(_tryRestore())),
    ]);
    // The session may already be active, or sign-in may finish without a
    // state change we can rely on, so poll briefly as a backstop. The poll
    // stops once restore has run or the listener starts something else.
    _restorePoll = Timer.periodic(
      const Duration(seconds: 2),
      (_) => unawaited(_tryRestore()),
    );
    unawaited(_tryRestore());
  }

  void dispose() {
    for (final sub in _subs) {
      sub.cancel();
    }
    _restorePoll?.cancel();
  }

  void _onQueueChanged() {
    final current = _manager.queueService.currentItem;
    if (current is AggregatedItem && current.isAudioLike) {
      _hadItem = true;
      if (!_restoring) {
        // The listener started something themselves; a pending restore of
        // the previous session must not replace it.
        _restoreDone = true;
        _restorePoll?.cancel();
      }
      _persist();
    } else if (current == null && _hadItem && !_restoring) {
      // Queue emptied by stopping/dismissing: forget the saved song.
      _hadItem = false;
      unawaited(_store.clear());
    }
  }

  void _maybePersist() {
    // A seek jumps far from the last saved position: save at once so a
    // reload right after seeking still lands in the right place.
    final positionMs = _manager.state.position.inMilliseconds;
    final savedMs = _lastPersistedPositionMs;
    if (savedMs != null && (positionMs - savedMs).abs() > 4000) {
      _persist();
      return;
    }
    final now = DateTime.now();
    final last = _lastPersist;
    if (last != null && now.difference(last) < const Duration(seconds: 3)) {
      return;
    }
    _persist();
  }

  void _persist() {
    final current = _manager.queueService.currentItem;
    if (current is! AggregatedItem || !current.isAudioLike) return;
    _lastPersist = DateTime.now();
    _lastPersistedPositionMs = _manager.state.position.inMilliseconds;

    final position = _manager.state.position;
    final duration = _manager.state.duration;
    if (duration > Duration.zero && position >= duration - _endGrace) {
      // Song effectively finished; do not resurrect it on reload.
      unawaited(_store.clear());
      return;
    }

    final items = _manager.queueService.items
        .whereType<AggregatedItem>()
        .toList(growable: false);
    if (items.isEmpty) return;
    var index = items.indexWhere((i) => i.id == current.id);
    if (index < 0) index = 0;

    unawaited(_store.save(LastPlaybackSession(
      serverId: current.serverId,
      itemIds: items.map((i) => i.id).toList(growable: false),
      index: index,
      positionMs: position.inMilliseconds,
      title: current.name,
      artist: current.artists.isNotEmpty
          ? current.artists.join(', ')
          : current.albumArtist,
      isAudiobook: current.isAudiobook,
    )));
  }

  Future<void> _tryRestore() async {
    if (_restoreDone || _restoring) return;
    if (_manager.queueService.currentItem != null) {
      _restoreDone = true;
      _restorePoll?.cancel();
      return;
    }
    final serverId = _session.activeServerId;
    if (serverId == null || _session.activeUserId == null) return;

    final saved = await _store.load();
    if (saved == null) {
      _restoreDone = true;
      _restorePoll?.cancel();
      return;
    }
    if (saved.serverId != serverId) return;
    if (saved.positionMs < _minRestorePosition.inMilliseconds) {
      _restoreDone = true;
      _restorePoll?.cancel();
      return;
    }

    _restoring = true;
    try {
      final request = await _browse.resolveLastSession(saved);
      if (request == null || request.items.isEmpty) {
        _restoreDone = true;
        _restorePoll?.cancel();
        return;
      }
      // The listener may have started something while we were resolving.
      if (_manager.queueService.currentItem != null) return;
      final current = request.items[request.startIndex];
      final runtime = current.runtime;
      if (runtime != null &&
          runtime > Duration.zero &&
          request.startPosition >= runtime - _endGrace) {
        await _store.clear();
        return;
      }
      await _manager.playItems(
        request.items,
        startIndex: request.startIndex,
        startPosition: request.startPosition,
        // Paused at the saved position: browsers block autoplay after a
        // reload, so the listener presses play to continue.
        autoPlay: false,
      );
      debugPrint(
        '[WebMusicResume] restored "${current.name}" paused at '
        '${request.startPosition.inSeconds}s',
      );
    } catch (e) {
      debugPrint('[WebMusicResume] restore failed: $e');
    } finally {
      _restoring = false;
      _restoreDone = true;
      _restorePoll?.cancel();
    }
  }
}
