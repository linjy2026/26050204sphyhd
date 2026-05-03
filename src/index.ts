import { config } from './config';
import { SignalingServer } from './signaling';
import { RoomManager, Room } from './room';
import { MediaServer, ConnectionManager, SignalingHandler } from './media';
import { SimulcastManager, LayerSelectionStrategy } from './simulcast';
import { BandwidthManager, CongestionState } from './bandwidth';
import { NackManager } from './nack';
import { RecordingManager } from './recording';
import { ScreenShareManager, ScreenShareQuality } from './screenshare';

// Export all types and modules
export * from './types';
export { config } from './config';
export { SignalingServer } from './signaling';
export { RoomManager, Room } from './room';
export { MediaServer, ConnectionManager, SignalingHandler } from './media';
export { SimulcastManager, LayerSelectionStrategy } from './simulcast';
export { BandwidthManager, CongestionState } from './bandwidth';
export { NackManager } from './nack';
export { RecordingManager } from './recording';
export { ScreenShareManager, ScreenShareQuality } from './screenshare';

/**
 * Main WebRTC SFU Server class that integrates all components
 */
class SfuServer {
  private signalingServer: SignalingServer;
  private roomManager: RoomManager;
  private mediaServer: MediaServer;
  private connectionManager: ConnectionManager;
  private signalingHandler: SignalingHandler;
  private simulcastManager: SimulcastManager;
  private bandwidthManager: BandwidthManager;
  private nackManager: NackManager;
  private recordingManager: RecordingManager;
  private screenShareManager: ScreenShareManager;

  private isStarted: boolean = false;

  constructor() {
    // Initialize managers
    this.signalingServer = new SignalingServer();
    this.roomManager = new RoomManager();
    this.mediaServer = new MediaServer();
    this.connectionManager = new ConnectionManager(this.mediaServer);
    this.simulcastManager = new SimulcastManager();
    this.bandwidthManager = new BandwidthManager();
    this.nackManager = new NackManager();
    this.recordingManager = new RecordingManager();
    this.screenShareManager = new ScreenShareManager();

    // Create signaling handler to connect all components
    this.signalingHandler = new SignalingHandler({
      signalingServer: this.signalingServer,
      roomManager: this.roomManager,
      mediaServer: this.mediaServer,
      connectionManager: this.connectionManager,
    });

    // Setup inter-manager communication
    this.setupInterManagerCommunication();
  }

  private setupInterManagerCommunication(): void {
    // Connect bandwidth manager to simulcast manager
    this.bandwidthManager.on('bandwidthEstimate', (estimate) => {
      this.simulcastManager.updateBandwidthEstimate(estimate);
    });

    // Connect room events
    this.roomManager.on('userJoinedRoom', (roomId, userId, userState) => {
      console.log(`[SfuServer] User ${userId} joined room ${roomId}`);
    });

    this.roomManager.on('userLeftRoom', (roomId, userId, userState) => {
      console.log(`[SfuServer] User ${userId} left room ${roomId}`);
      
      // Cleanup managers
      this.connectionManager.cleanupParticipant(roomId, userId);
      this.bandwidthManager.cleanupUser(userId);
      this.nackManager.cleanupUser(userId);
      this.screenShareManager.cleanupUser(userId);
    });

    this.roomManager.on('roomEmpty', (roomId) => {
      console.log(`[SfuServer] Room ${roomId} is empty`);
    });

    this.roomManager.on('roomDestroyed', (roomId) => {
      console.log(`[SfuServer] Room ${roomId} destroyed`);
      
      // Cleanup managers
      this.connectionManager.cleanupRoom(roomId);
      this.nackManager.cleanupRoom(roomId);
      this.screenShareManager.cleanupRoom(roomId);
      this.recordingManager.stopAllRoomRecordings(roomId);
    });

    // Connect connection manager events
    this.connectionManager.on('newProducer', (data) => {
      console.log(`[SfuServer] New producer: ${data.producerId} (kind: ${data.kind})`);
      
      // Register with simulcast manager
      const producer = this.connectionManager.getProducer(data.roomId, data.userId, data.producerId);
      if (producer) {
        this.simulcastManager.registerProducer(producer, data.userId);
        this.bandwidthManager.registerProducer(producer, data.userId, data.roomId);
        this.nackManager.registerProducer(producer, data.userId, data.roomId);
      }
    });

    this.connectionManager.on('newConsumer', (data) => {
      console.log(`[SfuServer] New consumer: ${data.consumerId} (producer: ${data.producerId})`);
      
      // Register with simulcast manager
      const consumer = this.connectionManager.getConsumer(data.roomId, data.userId, data.consumerId);
      if (consumer) {
        this.simulcastManager.registerConsumer(consumer, data.userId, data.producerId);
        this.bandwidthManager.registerConsumer(consumer, data.userId, data.roomId, data.producerId);
        this.nackManager.registerConsumer(consumer, data.userId, data.roomId, data.producerId);
      }
    });

    this.connectionManager.on('producerClosed', (data) => {
      console.log(`[SfuServer] Producer closed: ${data.producerId}`);
      
      // Unregister from managers
      this.simulcastManager.unregisterProducer(data.producerId);
      this.screenShareManager.unregisterScreenShareProducer(data.producerId);
    });

    this.connectionManager.on('consumerClosed', (data) => {
      console.log(`[SfuServer] Consumer closed: ${data.consumerId}`);
      
      // Unregister from managers
      this.simulcastManager.unregisterConsumer(data.consumerId);
    });
  }

  async start(): Promise<void> {
    if (this.isStarted) {
      console.warn('[SfuServer] Server is already started');
      return;
    }

    console.log('[SfuServer] Starting WebRTC SFU Server...');

    // Initialize media server first
    await this.mediaServer.initialize();

    // Start bandwidth manager
    this.bandwidthManager.start();

    // Start NACK manager
    this.nackManager.start();

    // Start screen share manager
    this.screenShareManager.start();

    // Start signaling server
    this.signalingServer.start();

    this.isStarted = true;

    console.log('[SfuServer] WebRTC SFU Server started successfully');
    console.log('[SfuServer] Configuration:');
    console.log(`  - WebSocket port: ${config.server.wsPort}`);
    console.log(`  - HTTP port: ${config.server.httpPort}`);
    console.log(`  - WebRTC listen IP: ${config.mediasoup.listenIp}`);
    console.log(`  - WebRTC announced IP: ${config.mediasoup.announcedIp}`);
    console.log(`  - WebRTC port range: ${config.mediasoup.minPort}-${config.mediasoup.maxPort}`);
    console.log(`  - Recordings directory: ${config.recording.outputDir}`);
  }

  async stop(): Promise<void> {
    if (!this.isStarted) {
      console.warn('[SfuServer] Server is not started');
      return;
    }

    console.log('[SfuServer] Stopping WebRTC SFU Server...');

    // Stop signaling server first
    this.signalingServer.stop();

    // Stop screen share manager
    this.screenShareManager.stop();

    // Stop NACK manager
    this.nackManager.stop();

    // Stop bandwidth manager
    this.bandwidthManager.stop();

    // Stop all recordings
    const activeRecordings = this.recordingManager.getActiveRecordings();
    for (const recording of activeRecordings) {
      await this.recordingManager.stopRecording(recording.id);
    }

    // Close media server
    await this.mediaServer.close();

    // Destroy all rooms
    this.roomManager.destroyAll();

    this.isStarted = false;

    console.log('[SfuServer] WebRTC SFU Server stopped');
  }

  isRunning(): boolean {
    return this.isStarted;
  }

  // Getter methods for managers
  getSignalingServer(): SignalingServer {
    return this.signalingServer;
  }

  getRoomManager(): RoomManager {
    return this.roomManager;
  }

  getMediaServer(): MediaServer {
    return this.mediaServer;
  }

  getConnectionManager(): ConnectionManager {
    return this.connectionManager;
  }

  getSimulcastManager(): SimulcastManager {
    return this.simulcastManager;
  }

  getBandwidthManager(): BandwidthManager {
    return this.bandwidthManager;
  }

  getNackManager(): NackManager {
    return this.nackManager;
  }

  getRecordingManager(): RecordingManager {
    return this.recordingManager;
  }

  getScreenShareManager(): ScreenShareManager {
    return this.screenShareManager;
  }
}

// Create a default instance
const sfuServer = new SfuServer();

// Handle graceful shutdown
process.on('SIGINT', async () => {
  console.log('\n[SfuServer] Received SIGINT, shutting down...');
  await sfuServer.stop();
  process.exit(0);
});

process.on('SIGTERM', async () => {
  console.log('\n[SfuServer] Received SIGTERM, shutting down...');
  await sfuServer.stop();
  process.exit(0);
});

// Export the main server class and default instance
export { SfuServer, sfuServer };

// Auto-start if run directly
if (require.main === module) {
  sfuServer.start().catch((error) => {
    console.error('[SfuServer] Failed to start:', error);
    process.exit(1);
  });
}
