<?php
// GENERATED CODE -- DO NOT EDIT!

namespace Udb\Core\Webrtc\Services\V1;

/**
 */
class RoomServiceClient extends \Grpc\BaseStub {

    /**
     * @param string $hostname hostname
     * @param array $opts channel options
     * @param \Grpc\Channel $channel (optional) re-use channel object
     */
    public function __construct($hostname, $opts, $channel = null) {
        parent::__construct($hostname, $opts, $channel);
    }

    /**
     * Create a room
     * @param \Udb\Core\Webrtc\Services\V1\CreateRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\CreateRoomResponse>
     */
    public function CreateRoom(\Udb\Core\Webrtc\Services\V1\CreateRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/CreateRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\CreateRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Get a room
     * @param \Udb\Core\Webrtc\Services\V1\GetRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\GetRoomResponse>
     */
    public function GetRoom(\Udb\Core\Webrtc\Services\V1\GetRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/GetRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\GetRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Update a room
     * @param \Udb\Core\Webrtc\Services\V1\UpdateRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\UpdateRoomResponse>
     */
    public function UpdateRoom(\Udb\Core\Webrtc\Services\V1\UpdateRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/UpdateRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\UpdateRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Close a room
     * @param \Udb\Core\Webrtc\Services\V1\CloseRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\CloseRoomResponse>
     */
    public function CloseRoom(\Udb\Core\Webrtc\Services\V1\CloseRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/CloseRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\CloseRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * List rooms
     * @param \Udb\Core\Webrtc\Services\V1\ListRoomsRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ListRoomsResponse>
     */
    public function ListRooms(\Udb\Core\Webrtc\Services\V1\ListRoomsRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/ListRooms',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ListRoomsResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * ── Recording / egress (master-plan 5.5) ───────────────────────────────────
     * Added to the EXISTING RoomService (not a new service) so the GOLDEN
     * service-set snapshot + sdk_manifest gates stay green (RPCs are subset-
     * checked). Handlers fail closed (FAILED_PRECONDITION, never UNIMPLEMENTED)
     * until UDB_WEBRTC_EGRESS_ENABLED is set and a real egress backend is wired.
     *
     * Start a composite recording/egress of a whole room.
     * @param \Udb\Core\Webrtc\Services\V1\StartRoomCompositeRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\StartRoomCompositeResponse>
     */
    public function StartRoomComposite(\Udb\Core\Webrtc\Services\V1\StartRoomCompositeRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/StartRoomComposite',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\StartRoomCompositeResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Start an egress of a single published track.
     * @param \Udb\Core\Webrtc\Services\V1\StartTrackEgressRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\StartTrackEgressResponse>
     */
    public function StartTrackEgress(\Udb\Core\Webrtc\Services\V1\StartTrackEgressRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/StartTrackEgress',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\StartTrackEgressResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Stop a running egress. `egress_id` must belong to the verified tenant.
     * @param \Udb\Core\Webrtc\Services\V1\StopEgressRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\StopEgressResponse>
     */
    public function StopEgress(\Udb\Core\Webrtc\Services\V1\StopEgressRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/StopEgress',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\StopEgressResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * List egress jobs for the verified tenant.
     * @param \Udb\Core\Webrtc\Services\V1\ListEgressRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ListEgressResponse>
     */
    public function ListEgress(\Udb\Core\Webrtc\Services\V1\ListEgressRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/ListEgress',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ListEgressResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Create a pass that lets people without an account join ONE room. The pass is
     * returned once and is not stored; put it in the link you send the guest.
     * @param \Udb\Core\Webrtc\Services\V1\CreateGuestPassRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\CreateGuestPassResponse>
     */
    public function CreateGuestPass(\Udb\Core\Webrtc\Services\V1\CreateGuestPassRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/CreateGuestPass',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\CreateGuestPassResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * List a room's guest passes, newest first. The passes themselves are not returned.
     * @param \Udb\Core\Webrtc\Services\V1\ListGuestPassesRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ListGuestPassesResponse>
     */
    public function ListGuestPasses(\Udb\Core\Webrtc\Services\V1\ListGuestPassesRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/ListGuestPasses',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ListGuestPassesResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Revoke a guest pass: nobody joins with it again, and guests who joined with
     * it are removed from the call unless keep_connected is set.
     * @param \Udb\Core\Webrtc\Services\V1\RevokeGuestPassRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\RevokeGuestPassResponse>
     */
    public function RevokeGuestPass(\Udb\Core\Webrtc\Services\V1\RevokeGuestPassRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/RevokeGuestPass',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\RevokeGuestPassResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Join the pass's room as a guest, without an account or a bearer: the pass is
     * the credential. Needs a LiveKit SFU; the answer carries the LiveKit URL and a
     * short-lived token for this room and this guest only.
     * @param \Udb\Core\Webrtc\Services\V1\JoinRoomAsGuestRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\JoinRoomAsGuestResponse>
     */
    public function JoinRoomAsGuest(\Udb\Core\Webrtc\Services\V1\JoinRoomAsGuestRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.RoomService/JoinRoomAsGuest',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\JoinRoomAsGuestResponse', 'decode'],
        $metadata, $options);
    }

}
