/// Pure-Dart core for Spooky local-first sync (framework-agnostic).
///
/// Mirrors `@spooky-sync/core`. Query subscriptions are exposed as Dart
/// `Stream`s so a Flutter app can consume them with `StreamBuilder`.
library;

export 'src/sp00ky_client.dart';
export 'src/types.dart';
export 'src/surreal/value.dart'
    show RecordId, SurrealDuration, generateId, generateNewTableId;
export 'src/events/event_system.dart'
    show EventSystem, SpookyEvent, PushEventOptions, EventSubscriptionOptions;
export 'src/ffi/stream_update.dart'
    show
        StreamUpdate,
        ViewDelta,
        DeltaRecord,
        RecordVersion,
        RecordVersionArray,
        SspException;
export 'src/kernel/events.dart'
    show RuntimeEvent, OutEvent, MutationEmittedEvent, LogLevel;
export 'src/mutation/rows.dart'
    show FailedMutationRow, FailedMutationError, FailedErrorKind, RevertKind;
export 'src/boot/preload_saga.dart' show PreloadFailedError;
export 'src/modules/query_host.dart' show QueryHost;
export 'src/state/client_state.dart' show ClientState, QueryEntry, TabRole;
export 'src/state/lifecycle.dart' show QueryPhase, RemotePhase;
export 'src/utils/duration_utils.dart'
    show QueryTimeToLive, defaultTtl, parseDuration;
export 'src/utils/parser.dart' show ColumnSchema;
export 'src/utils/semver.dart' show semverGt;
export 'src/surreal/remote_client.dart'
    show RemoteSurrealClient, WebSocketSurrealClient, LiveMessage;
export 'src/modules/auth/auth_service.dart' show AuthService, AuthEventTypes;
export 'src/modules/bucket.dart' show BucketHandle, bucketContentToBytes;
export 'src/services/blobs/blob_cache.dart' show BlobCacheStats, BlobKey;
export 'src/modules/feature_flag/feature_flag.dart'
    show FeatureFlagModule, FeatureFlagHandle, FeatureFlagSnapshot;
export 'src/modules/app_release/app_release.dart'
    show AppReleaseModule, AppReleaseHandle, AppReleaseSnapshot;
export 'src/modules/query_builder.dart'
    show QueryBuilder, QueryOp, QueryObserver, RelationPlan;
export 'src/modules/relationships.dart' show SchemaRelationship;
export 'src/modules/channel/channel.dart'
    show
        ChannelsConfig,
        ChannelPredictRule,
        ChannelShareConfig,
        SharedWrite,
        ChannelShareRule,
        ChannelRelayConfig,
        ChannelState,
        ChannelStatus,
        ChannelOp,
        ChannelOpKind,
        ChannelAcceptRule,
        ChannelWire,
        ChannelMessage,
        InterestMessage,
        Interest,
        ChannelTransport,
        ChannelTransportFactory,
        TransportHooks,
        PeerRef,
        PeerLinkStatus,
        Hlc,
        ChannelScope,
        ChannelWhereNode,
        ChannelCondition,
        ChannelOr,
        matchesWhere,
        RtcPeerConnection,
        RtcPeerConnectionFactory,
        RtcDataChannel,
        RtcDescription;
export 'src/modules/channel/room.dart'
    show
        roomLink,
        RoomLink,
        RoomLinkFactory,
        RoomLinkHooks,
        RoomLinkOptions,
        RoomTimer,
        roomTransport,
        RoomTransportOptions,
        splitTransport,
        sameUser;
export 'src/modules/channel/webrtc.dart'
    show
        webrtcTransport,
        WebRtcOptions,
        SignalPort,
        Signal,
        OutgoingSignal,
        SignalKind,
        surrealSignal,
        SignalRemote;

export 'src/modules/auth/sp00ky_auth.dart'
    show
        Sp00kyAuth,
        AuthVerificationError,
        SignOutContext,
        SignOutHook,
        SignOutHooks,
        Sp00kyAuthImpersonation,
        impersonationAccess;
export 'src/modules/push/push.dart'
    show
        PushModule,
        PushKind,
        PushPlatform,
        ApnsEnvironment,
        PushPermission,
        PushToken,
        PushInfo,
        FirebaseClientConfig,
        PushDevice,
        PushMessageInput,
        PushMessage,
        PushPayload,
        PushError,
        PushErrorCode,
        PushSyncStatus,
        PushRecord,
        pushEndpointKey,
        decidePushSync,
        PushSyncInput,
        PushSyncDecision,
        PushSyncDone,
        PushSyncNeedsServer,
        PushSyncDropRows,
        PushSyncRegister;
export 'src/client/worker_protocol.dart' show WorkerFailure;
