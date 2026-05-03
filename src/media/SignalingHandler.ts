import { EventEmitter } from 'events';
import { WebSocket } from 'ws';
import {
  SignalingMessage,
  SignalingMessageType,
  JoinRoomRequest,
  CreateTransportRequest,
  ConnectTransportRequest,
  ProduceRequest,
  ConsumeRequest,
  UserRole,
} from '../types';
import { SignalingServer } from '../signaling';
import { RoomManager, Room } from '../room';
import { MediaServer } from './MediaServer';
import { ConnectionManager } from './ConnectionManager';

interface SignalingHandlerOptions {
  signalingServer: SignalingServer;
  roomManager: RoomManager;
  mediaServer: MediaServer;
  connectionManager: ConnectionManager;
}

class SignalingHandler extends EventEmitter {
  private signalingServer: SignalingServer;
  private roomManager: RoomManager;
  private mediaServer: MediaServer;
  private connectionManager: ConnectionManager;

  private connectionToUserId: Map<string, string> = new Map();
  private connectionToRoomId: Map<string, string> = new Map();
  private pendingTransactions: Map<string, {
    resolve: (value: unknown) => void;
    reject: (reason: unknown) => void;
    timeout: NodeJS.Timeout;
  }> = new Map();

  constructor(options: SignalingHandlerOptions) {
    super();
    this.signalingServer = options.signalingServer;
    this.roomManager = options.roomManager;
    this.mediaServer = options.mediaServer;
    this.connectionManager = options.connectionManager;

    this.setupListeners();
  }

  private setupListeners(): void {
    this.signalingServer.on('message', (connectionId: string, message: SignalingMessage, context) => {
      this.handleMessage(connectionId, message).catch((error) => {
        console.error(`Error handling message from ${connectionId}:`, error);
        if (message.transactionId) {
          const conn = this.signalingServer.getConnection(connectionId);
          if (conn) {
            this.signalingServer.sendError(conn.socket, message.transactionId, error.message);
          }
        }
      });
    });

    this.signalingServer.on('disconnection', (connectionId: string, context) => {
      this.handleDisconnection(connectionId);
    });

    this.connectionManager.on('newProducer', (data: {
      roomId: string;
      userId: string;
      producerId: string;
      kind: 'audio' | 'video';
    }) => {
      this.notifyNewProducer(data);
    });

    this.connectionManager.on('producerClosed', (data: {
      roomId: string;
      userId: string;
      producerId: string;
    }) => {
      this.notifyProducerClosed(data);
    });
  }

  private async handleMessage(connectionId: string, message: SignalingMessage): Promise<void> {
    const conn = this.signalingServer.getConnection(connectionId);
    if (!conn) {
      console.warn(`Received message for unknown connection: ${connectionId}`);
      return;
    }

    const transactionId = message.transactionId || '';

    console.log(`[${connectionId}] Handling message type: ${message.type}`);

    switch (message.type) {
      case 'joinRoom':
        await this.handleJoinRoom(connectionId, conn.socket, message.data as JoinRoomRequest, transactionId);
        break;

      case 'leaveRoom':
        await this.handleLeaveRoom(connectionId, transactionId);
        break;

      case 'getRouterRtpCapabilities':
        await this.handleGetRouterRtpCapabilities(connectionId, conn.socket, transactionId);
        break;

      case 'createTransport':
        await this.handleCreateTransport(connectionId, conn.socket, message.data as CreateTransportRequest, transactionId);
        break;

      case 'connectTransport':
        await this.handleConnectTransport(connectionId, conn.socket, message.data as ConnectTransportRequest, transactionId);
        break;

      case 'produce':
        await this.handleProduce(connectionId, conn.socket, message.data as ProduceRequest, transactionId);
        break;

      case 'consume':
        await this.handleConsume(connectionId, conn.socket, message.data as ConsumeRequest, transactionId);
        break;

      case 'consumerResume':
        await this.handleConsumerResume(connectionId, conn.socket, message.data as { consumerId: string }, transactionId);
        break;

      case 'muteAudio':
        await this.handleMuteAudio(connectionId, conn.socket, transactionId);
        break;

      case 'unmuteAudio':
        await this.handleUnmuteAudio(connectionId, conn.socket, transactionId);
        break;

      case 'muteVideo':
        await this.handleMuteVideo(connectionId, conn.socket, transactionId);
        break;

      case 'unmuteVideo':
        await this.handleUnmuteVideo(connectionId, conn.socket, transactionId);
        break;

      case 'startScreenShare':
        await this.handleStartScreenShare(connectionId, conn.socket, transactionId);
        break;

      case 'stopScreenShare':
        await this.handleStopScreenShare(connectionId, conn.socket, transactionId);
        break;

      case 'kickUser':
        await this.handleKickUser(connectionId, conn.socket, message.data as { targetUserId: string }, transactionId);
        break;

      case 'muteUser':
        await this.handleMuteUser(connectionId, conn.socket, message.data as { targetUserId: string }, transactionId);
        break;

      case 'unmuteUser':
        await this.handleUnmuteUser(connectionId, conn.socket, message.data as { targetUserId: string }, transactionId);
        break;

      case 'startRecording':
        await this.handleStartRecording(connectionId, conn.socket, transactionId);
        break;

      case 'stopRecording':
        await this.handleStopRecording(connectionId, conn.socket, transactionId);
        break;

      default:
        console.warn(`Unknown message type: ${message.type}`);
        this.signalingServer.sendError(conn.socket, transactionId, `Unknown message type: ${message.type}`);
    }
  }

  private async handleJoinRoom(
    connectionId: string,
    socket: WebSocket,
    request: JoinRoomRequest,
    transactionId: string
  ): Promise<void> {
    const { roomId, userId, userName, role = UserRole.PARTICIPANT } = request;

    if (!roomId || !userId || !userName) {
      this.signalingServer.sendError(socket, transactionId, 'Missing required fields: roomId, userId, userName');
      return;
    }

    // Initialize room in media server
    await this.connectionManager.initializeRoom(roomId);

    // Join room
    const { room, userState } = this.roomManager.joinRoom(roomId, userId, userName, role);

    // Update connection mappings
    this.connectionToUserId.set(connectionId, userId);
    this.connectionToRoomId.set(connectionId, roomId);
    this.signalingServer.setConnectionRoom(connectionId, roomId);
    this.signalingServer.setConnectionUser(connectionId, userId);

    // Get existing producers in the room
    const existingProducers = this.connectionManager.getAllProducersInRoom(roomId);
    const otherProducers = existingProducers.filter(p => p.userId !== userId);

    const response = {
      joined: true,
      roomId,
      userId,
      role,
      participants: Array.from(room.getAllUsers().entries()).map(([id, state]) => ({
        id,
        name: state.name,
        role: state.role,
        isAudioMuted: state.isAudioMuted,
        isVideoMuted: state.isVideoMuted,
        isScreenSharing: state.isScreenSharing,
      })),
      existingProducers: otherProducers.map(p => ({
        userId: p.userId,
        producerId: p.producer.id,
        kind: p.producer.kind,
      })),
    };

    this.signalingServer.sendResponse(socket, transactionId, response);

    // Notify other participants
    this.signalingServer.broadcastToRoom(roomId, {
      type: 'participantJoined',
      data: {
        id: userId,
        name: userState.name,
        role: userState.role,
        isAudioMuted: userState.isAudioMuted,
        isVideoMuted: userState.isVideoMuted,
        isScreenSharing: userState.isScreenSharing,
      },
    }, connectionId);

    console.log(`User ${userId} joined room ${roomId}`);
  }

  private async handleLeaveRoom(connectionId: string, transactionId: string): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);
    const conn = this.signalingServer.getConnection(connectionId);

    if (!userId || !roomId || !conn) {
      if (conn) {
        this.signalingServer.sendError(conn.socket, transactionId, 'Not in a room');
      }
      return;
    }

    // Send BYE to all other participants first
    this.signalingServer.broadcastToRoom(roomId, {
      type: 'bye',
      data: { 
        userId, 
        reason: 'user left room',
        timestamp: Date.now(),
      },
    }, connectionId);

    // Cleanup media connections
    await this.connectionManager.cleanupParticipant(roomId, userId);

    // Leave room
    const left = this.roomManager.leaveRoom(roomId, userId);

    // Clear mappings
    this.connectionToUserId.delete(connectionId);
    this.connectionToRoomId.delete(connectionId);
    this.signalingServer.setConnectionRoom(connectionId, null);
    this.signalingServer.setConnectionUser(connectionId, null);

    this.signalingServer.sendResponse(conn.socket, transactionId, { left: true });

    if (left) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'participantLeft',
        data: { userId },
      }, connectionId);
    }

    console.log(`User ${userId} left room ${roomId}, bye message sent`);
  }

  private async handleGetRouterRtpCapabilities(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const rtpCapabilities = this.connectionManager.getRouterRtpCapabilities(roomId);

    if (!rtpCapabilities) {
      this.signalingServer.sendError(socket, transactionId, 'Room not initialized');
      return;
    }

    this.signalingServer.sendResponse(socket, transactionId, { rtpCapabilities });
  }

  private async handleCreateTransport(
    connectionId: string,
    socket: WebSocket,
    request: CreateTransportRequest,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    // Create both send and receive transports
    const sendTransport = await this.connectionManager.createSendTransport(roomId, userId);
    const recvTransport = await this.connectionManager.createRecvTransport(roomId, userId);

    const response = {
      sendTransport: {
        id: sendTransport.id,
        iceParameters: sendTransport.iceParameters,
        iceCandidates: sendTransport.iceCandidates,
        dtlsParameters: sendTransport.dtlsParameters,
        sctpParameters: sendTransport.sctpParameters,
      },
      recvTransport: {
        id: recvTransport.id,
        iceParameters: recvTransport.iceParameters,
        iceCandidates: recvTransport.iceCandidates,
        dtlsParameters: recvTransport.dtlsParameters,
        sctpParameters: recvTransport.sctpParameters,
      },
    };

    this.signalingServer.sendResponse(socket, transactionId, response);
    console.log(`Transports created for user ${userId} in room ${roomId}`);
  }

  private async handleConnectTransport(
    connectionId: string,
    socket: WebSocket,
    request: ConnectTransportRequest,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const { transportId, dtlsParameters } = request;

    if (!transportId || !dtlsParameters) {
      this.signalingServer.sendError(socket, transactionId, 'Missing transportId or dtlsParameters');
      return;
    }

    await this.connectionManager.connectTransport(roomId, userId, transportId, dtlsParameters);

    this.signalingServer.sendResponse(socket, transactionId, { connected: true });
  }

  private async handleProduce(
    connectionId: string,
    socket: WebSocket,
    request: ProduceRequest,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const { transportId, kind, rtpParameters, appData } = request;

    if (!transportId || !kind || !rtpParameters) {
      this.signalingServer.sendError(socket, transactionId, 'Missing required fields');
      return;
    }

    const producer = await this.connectionManager.produce(
      roomId,
      userId,
      transportId,
      kind,
      rtpParameters,
      appData
    );

    this.signalingServer.sendResponse(socket, transactionId, {
      producerId: producer.id,
      kind: producer.kind,
    });
  }

  private async handleConsume(
    connectionId: string,
    socket: WebSocket,
    request: ConsumeRequest,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const { transportId, producerId, rtpCapabilities, paused, preferredLayers } = request;

    if (!transportId || !producerId || !rtpCapabilities) {
      this.signalingServer.sendError(socket, transactionId, 'Missing required fields');
      return;
    }

    const consumer = await this.connectionManager.consume(
      roomId,
      userId,
      transportId,
      producerId,
      rtpCapabilities,
      paused,
      preferredLayers
    );

    this.signalingServer.sendResponse(socket, transactionId, {
      consumerId: consumer.id,
      producerId,
      kind: consumer.kind,
      rtpParameters: consumer.rtpParameters,
      paused: consumer.paused,
      producerPaused: consumer.producerPaused,
      preferredLayers: preferredLayers || null,
    });
  }

  private async handleConsumerResume(
    connectionId: string,
    socket: WebSocket,
    data: { consumerId: string },
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const { consumerId } = data;
    const consumer = this.connectionManager.getConsumer(roomId, userId, consumerId);

    if (!consumer) {
      this.signalingServer.sendError(socket, transactionId, `Consumer ${consumerId} not found`);
      return;
    }

    await consumer.resume();

    this.signalingServer.sendResponse(socket, transactionId, { resumed: true });
  }

  private async handleMuteAudio(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const muted = room.muteAudio(userId);
    this.signalingServer.sendResponse(socket, transactionId, { muted });

    if (muted) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'audioMuted',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleUnmuteAudio(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const unmuted = room.unmuteAudio(userId);
    this.signalingServer.sendResponse(socket, transactionId, { unmuted });

    if (unmuted) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'audioUnmuted',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleMuteVideo(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const muted = room.muteVideo(userId);
    this.signalingServer.sendResponse(socket, transactionId, { muted });

    if (muted) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'videoMuted',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleUnmuteVideo(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const unmuted = room.unmuteVideo(userId);
    this.signalingServer.sendResponse(socket, transactionId, { unmuted });

    if (unmuted) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'videoUnmuted',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleStartScreenShare(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const started = room.startScreenShare(userId);
    this.signalingServer.sendResponse(socket, transactionId, { started });

    if (started) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'screenShareStarted',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleStopScreenShare(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const stopped = room.stopScreenShare(userId);
    this.signalingServer.sendResponse(socket, transactionId, { stopped });

    if (stopped) {
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'screenShareStopped',
        data: { userId },
      }, connectionId);
    }
  }

  private async handleKickUser(
    connectionId: string,
    socket: WebSocket,
    data: { targetUserId: string },
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const { targetUserId } = data;
    const kicked = room.kickUser(userId, targetUserId);

    if (!kicked) {
      this.signalingServer.sendError(socket, transactionId, 'Permission denied or user not found');
      return;
    }

    // Find target user's connections and kick them
    const targetConnections = this.signalingServer.getConnectionsByUserId(targetUserId);
    for (const conn of targetConnections) {
      if (conn.roomId === roomId) {
        this.signalingServer.sendMessage(conn.socket, {
          type: 'kicked',
          data: { reason: 'Kicked by administrator' },
        });

        // Cleanup media connections
        await this.connectionManager.cleanupParticipant(roomId, targetUserId);
        
        // Leave room
        this.roomManager.leaveRoom(roomId, targetUserId);
        
        // Close connection
        conn.socket.close();
      }
    }

    this.signalingServer.sendResponse(socket, transactionId, { kicked: true });

    this.signalingServer.broadcastToRoom(roomId, {
      type: 'userKicked',
      data: { targetUserId, adminUserId: userId },
    }, connectionId);
  }

  private async handleMuteUser(
    connectionId: string,
    socket: WebSocket,
    data: { targetUserId: string },
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    // Check permission (simplified - allow muting if user is in same room)
    // In a real system, you would check roles
    const { targetUserId } = data;
    
    const audioMuted = room.muteAudio(targetUserId);
    const videoMuted = room.muteVideo(targetUserId);

    this.signalingServer.sendResponse(socket, transactionId, { audioMuted, videoMuted });

    // Notify target user
    const targetConnections = this.signalingServer.getConnectionsByUserId(targetUserId);
    for (const conn of targetConnections) {
      if (conn.roomId === roomId) {
        this.signalingServer.sendMessage(conn.socket, {
          type: 'mutedByAdmin',
          data: { adminUserId: userId },
        });
      }
    }
  }

  private async handleUnmuteUser(
    connectionId: string,
    socket: WebSocket,
    data: { targetUserId: string },
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const { targetUserId } = data;
    
    const audioUnmuted = room.unmuteAudio(targetUserId);
    const videoUnmuted = room.unmuteVideo(targetUserId);

    this.signalingServer.sendResponse(socket, transactionId, { audioUnmuted, videoUnmuted });
  }

  private async handleStartRecording(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    // Check if already recording
    const state = room.getState();
    if (state.recordingId) {
      this.signalingServer.sendError(socket, transactionId, 'Already recording');
      return;
    }

    // Generate recording ID
    const recordingId = `rec_${Date.now()}`;
    room.setRecording(recordingId);

    this.signalingServer.sendResponse(socket, transactionId, { recordingId, started: true });

    this.signalingServer.broadcastToRoom(roomId, {
      type: 'recordingStarted',
      data: { recordingId },
    }, connectionId);
  }

  private async handleStopRecording(
    connectionId: string,
    socket: WebSocket,
    transactionId: string
  ): Promise<void> {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (!userId || !roomId) {
      this.signalingServer.sendError(socket, transactionId, 'Not in a room');
      return;
    }

    const room = this.roomManager.getRoom(roomId);
    if (!room) {
      this.signalingServer.sendError(socket, transactionId, 'Room not found');
      return;
    }

    const state = room.getState();
    if (!state.recordingId) {
      this.signalingServer.sendError(socket, transactionId, 'Not recording');
      return;
    }

    const recordingId = state.recordingId;
    room.setRecording(null);

    this.signalingServer.sendResponse(socket, transactionId, { recordingId, stopped: true });

    this.signalingServer.broadcastToRoom(roomId, {
      type: 'recordingStopped',
      data: { recordingId },
    }, connectionId);
  }

  private handleDisconnection(connectionId: string): void {
    const userId = this.connectionToUserId.get(connectionId);
    const roomId = this.connectionToRoomId.get(connectionId);

    if (userId && roomId) {
      // Send BYE to all other participants first (synchronous)
      this.signalingServer.broadcastToRoom(roomId, {
        type: 'bye',
        data: { 
          userId, 
          reason: 'user disconnected',
          timestamp: Date.now(),
        },
      }, connectionId);

      // Cleanup media connections
      this.connectionManager.cleanupParticipant(roomId, userId)
        .then(() => {
          // Leave room
          this.roomManager.leaveRoom(roomId, userId);

          // Notify other participants
          this.signalingServer.broadcastToRoom(roomId, {
            type: 'participantLeft',
            data: { userId },
          }, connectionId);

          console.log(`User ${userId} disconnected from room ${roomId}, bye message sent`);
        })
        .catch((error) => {
          console.error(`Error cleaning up participant ${userId}:`, error);
        });
    }

    // Clear mappings
    this.connectionToUserId.delete(connectionId);
    this.connectionToRoomId.delete(connectionId);
  }

  private notifyNewProducer(data: {
    roomId: string;
    userId: string;
    producerId: string;
    kind: 'audio' | 'video';
  }): void {
    this.signalingServer.broadcastToRoom(data.roomId, {
      type: 'newProducer',
      data: {
        userId: data.userId,
        producerId: data.producerId,
        kind: data.kind,
      },
    });
  }

  private notifyProducerClosed(data: {
    roomId: string;
    userId: string;
    producerId: string;
  }): void {
    this.signalingServer.broadcastToRoom(data.roomId, {
      type: 'producerClosed',
      data: {
        userId: data.userId,
        producerId: data.producerId,
      },
    });
  }
}

export { SignalingHandler };
