<?php
// GENERATED CODE -- DO NOT EDIT!

namespace Udb\Core\Webrtc\Services\V1;

/**
 */
class PeerServiceClient extends \Grpc\BaseStub {

    /**
     * @param string $hostname hostname
     * @param array $opts channel options
     * @param \Grpc\Channel $channel (optional) re-use channel object
     */
    public function __construct($hostname, $opts, $channel = null) {
        parent::__construct($hostname, $opts, $channel);
    }

    /**
     * Join a room
     * @param \Udb\Core\Webrtc\Services\V1\JoinRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\JoinRoomResponse>
     */
    public function JoinRoom(\Udb\Core\Webrtc\Services\V1\JoinRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/JoinRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\JoinRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Join a room and atomically mint TURN credentials for the freshly-inserted peer
     * @param \Udb\Core\Webrtc\Services\V1\JoinSessionRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\JoinSessionResponse>
     */
    public function JoinSession(\Udb\Core\Webrtc\Services\V1\JoinSessionRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/JoinSession',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\JoinSessionResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Come back into a call as the SAME peer: after a page reload, a lost network,
     * or when the media-server token ran out before it was used. Takes the
     * resume_token of the join; adds no second participant.
     * @param \Udb\Core\Webrtc\Services\V1\ResumeSessionRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ResumeSessionResponse>
     */
    public function ResumeSession(\Udb\Core\Webrtc\Services\V1\ResumeSessionRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/ResumeSession',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ResumeSessionResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Leave the call the resume_token belongs to: that peer and no other, member
     * or guest. The token is the only credential, so a page that is closing can
     * still hang up. Leaving twice is not an error.
     * @param \Udb\Core\Webrtc\Services\V1\LeaveSessionRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\LeaveSessionResponse>
     */
    public function LeaveSession(\Udb\Core\Webrtc\Services\V1\LeaveSessionRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/LeaveSession',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\LeaveSessionResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Control a call: see who is in it and who waits, let a person in or turn them
     * away, change a role, mute, remove, end it for everyone. With
     * actor_resume_token the holder must be a host of the room; without it the
     * caller's own scope decides.
     * @param \Udb\Core\Webrtc\Services\V1\ControlCallRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ControlCallResponse>
     */
    public function ControlCall(\Udb\Core\Webrtc\Services\V1\ControlCallRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/ControlCall',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ControlCallResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Leave a room
     * @param \Udb\Core\Webrtc\Services\V1\LeaveRoomRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\LeaveRoomResponse>
     */
    public function LeaveRoom(\Udb\Core\Webrtc\Services\V1\LeaveRoomRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/LeaveRoom',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\LeaveRoomResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * Get a peer
     * @param \Udb\Core\Webrtc\Services\V1\GetPeerRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\GetPeerResponse>
     */
    public function GetPeer(\Udb\Core\Webrtc\Services\V1\GetPeerRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/GetPeer',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\GetPeerResponse', 'decode'],
        $metadata, $options);
    }

    /**
     * List peers
     * @param \Udb\Core\Webrtc\Services\V1\ListPeersRequest $argument input argument
     * @param array $metadata metadata
     * @param array $options call options
     * @return \Grpc\UnaryCall<\Udb\Core\Webrtc\Services\V1\ListPeersResponse>
     */
    public function ListPeers(\Udb\Core\Webrtc\Services\V1\ListPeersRequest $argument,
      $metadata = [], $options = []) {
        return $this->_simpleRequest('/udb.core.webrtc.services.v1.PeerService/ListPeers',
        $argument,
        ['\Udb\Core\Webrtc\Services\V1\ListPeersResponse', 'decode'],
        $metadata, $options);
    }

}
