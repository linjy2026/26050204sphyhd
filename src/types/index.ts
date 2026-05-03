import { Consumer, Producer, Transport } from 'mediasoup/lib/types';
import { WebSocket } from 'ws';

// 用户角色
export enum UserRole {
  ADMIN = 'admin',
  MODERATOR = 'moderator',
  PARTICIPANT = 'participant'
}

// 用户状态
export interface UserState {
  id: string;
  name: string;
  role: UserRole;
  isAudioMuted: boolean;
  isVideoMuted: boolean;
  isScreenSharing: boolean;
  joinTime: number;
}

// 房间状态
export interface RoomState {
  id: string;
  name: string;
  createdAt: number;
  participants: Map<string, RoomParticipant>;
  recordingId: string | null;
}

// 房间参与者
export interface RoomParticipant {
  userId: string;
  transports: Map<string, Transport>;
  producers: Map<string, Producer>;
  consumers: Map<string, Consumer>;
  socket: WebSocket;
}

// 媒体统计
export interface MediaStats {
  producerId: string;
  kind: 'audio' | 'video';
  timestamp: number;
  bytesSent: number;
  bytesReceived: number;
  packetsSent: number;
  packetsReceived: number;
  packetsLost: number;
  rtt: number;
  jitter: number;
}

// 带宽估计
export interface BandwidthEstimate {
  userId: string;
  timestamp: number;
  uplinkBitrate: number;
  downlinkBitrate: number;
  availableBitrate: number;
}

// 信令消息类型
export type SignalingMessageType = 
  // 连接相关
  | 'joinRoom'
  | 'leaveRoom'
  | 'disconnect'
  | 'bye'
  
  // WebRTC 相关
  | 'createTransport'
  | 'connectTransport'
  | 'produce'
  | 'consume'
  | 'consumerResume'
  | 'getRouterRtpCapabilities'
  
  // 媒体控制
  | 'muteAudio'
  | 'unmuteAudio'
  | 'muteVideo'
  | 'unmuteVideo'
  | 'startScreenShare'
  | 'stopScreenShare'
  
  // 房间管理
  | 'kickUser'
  | 'muteUser'
  | 'unmuteUser'
  
  // 录制
  | 'startRecording'
  | 'stopRecording'
  
  // 响应
  | 'response'
  | 'error';

// 基础信令消息
export interface SignalingMessage {
  type: SignalingMessageType;
  transactionId?: string;
  roomId?: string;
  userId?: string;
  data?: unknown;
}

// 加入房间请求
export interface JoinRoomRequest {
  roomId: string;
  userId: string;
  userName: string;
  role?: UserRole;
  rtpCapabilities?: RtpCapabilities;
}

// 创建传输请求
export interface CreateTransportRequest {
  sctpCapabilities?: SctpCapabilities;
}

// 连接传输请求
export interface ConnectTransportRequest {
  transportId: string;
  dtlsParameters: DtlsParameters;
}

// 生产请求
export interface ProduceRequest {
  transportId: string;
  kind: 'audio' | 'video';
  rtpParameters: RtpParameters;
  appData?: Record<string, unknown>;
}

// 消费请求
export interface ConsumeRequest {
  transportId: string;
  producerId: string;
  rtpCapabilities: RtpCapabilities;
  paused?: boolean;
  preferredLayers?: SimulcastLayer;
}

// Simulcast 层
export interface SimulcastLayer {
  spatialLayer: number;
  temporalLayer: number;
}

// 以下是 mediasoup 相关类型的简化定义
export interface RtpCapabilities {
  codecs?: RtpCodecCapability[];
  headerExtensions?: RtpHeaderExtension[];
}

export interface RtpCodecCapability {
  kind: 'audio' | 'video';
  mimeType: string;
  preferredPayloadType?: number;
  clockRate: number;
  channels?: number;
  parameters?: Record<string, unknown>;
}

export interface RtpHeaderExtension {
  kind: 'audio' | 'video';
  uri: string;
  preferredId?: number;
  preferredEncrypt?: boolean;
  direction?: string;
}

export interface SctpCapabilities {
  numStreams: {
    OS: number;
    MIS: number;
  };
}

export interface DtlsParameters {
  role?: 'auto' | 'client' | 'server';
  fingerprints: DtlsFingerprint[];
}

export interface DtlsFingerprint {
  algorithm: string;
  value: string;
}

export interface RtpParameters {
  mid?: string;
  codecs: RtpCodecParameters[];
  headerExtensions?: RtpHeaderExtensionParameters[];
  encodings: RtpEncodingParameters[];
  rtcp?: RtcpParameters;
}

export interface RtpCodecParameters {
  mimeType: string;
  payloadType: number;
  clockRate: number;
  channels?: number;
  parameters?: Record<string, unknown>;
  rtcpFeedback?: RtcpFeedback[];
}

export interface RtcpFeedback {
  type: string;
  parameter?: string;
}

export interface RtpHeaderExtensionParameters {
  uri: string;
  id: number;
  encrypted?: boolean;
  parameters?: Record<string, unknown>;
}

export interface RtpEncodingParameters {
  ssrc?: number;
  rid?: string;
  codecPayloadType?: number;
  dtx?: boolean;
  scalableEncodingMode?: string;
  scaleResolutionDownBy?: number;
  maxBitrate?: number;
  minBitrate?: number;
  maxFramerate?: number;
  adaptivePtime?: boolean;
  ptime?: number;
  priority?: string;
  networkPriority?: string;
  rtx?: RtpEncodingRtx;
}

export interface RtpEncodingRtx {
  ssrc?: number;
}

export interface RtcpParameters {
  cname?: string;
  reducedSize?: boolean;
  mux?: boolean;
}

// NACK 配置
export interface NackConfig {
  enabled: boolean;
  maxNacks: number;
  nackInterval: number;
  reorderingWindow: number;
}

// 拥塞控制配置
export interface CongestionControlConfig {
  enabled: boolean;
  initialBitrate: number;
  minBitrate: number;
  maxBitrate: number;
  maxPaddingBitrate: number;
  useNack: boolean;
  usePli: boolean;
  useFir: boolean;
}

// 录制配置
export interface RecordingConfig {
  outputDir: string;
  format: 'webm' | 'mp4';
  includeAudio: boolean;
  includeVideo: boolean;
  videoCodec: 'vp8' | 'vp9' | 'h264';
  audioCodec: 'opus' | 'pcm';
}

// 房间配置
export interface RoomConfig {
  maxParticipants: number;
  simulcast: {
    enabled: boolean;
    layers: number;
  };
  nack: NackConfig;
  congestionControl: CongestionControlConfig;
  recording: RecordingConfig;
}
