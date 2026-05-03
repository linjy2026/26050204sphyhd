import { EventEmitter } from 'events';
import { Producer, Consumer, RtpParameters, RtpEncodingParameters } from 'mediasoup/lib/types';

export enum ScreenShareQuality {
  LOW = 'low',
  MEDIUM = 'medium',
  HIGH = 'high',
  DYNAMIC = 'dynamic',
}

interface ScreenShareProducerInfo {
  producerId: string;
  userId: string;
  roomId: string;
  startedAt: number;
  quality: ScreenShareQuality;
  isPaused: boolean;
  appData: Record<string, unknown>;
  
  // Encoding info
  originalRtpParameters?: RtpParameters;
  currentBitrate: number;
  targetBitrate: number;
}

interface ScreenShareConsumerInfo {
  consumerId: string;
  producerId: string;
  userId: string;
  roomId: string;
  startedAt: number;
  isPaused: boolean;
  preferredLayers?: { spatialLayer: number; temporalLayer: number };
}

interface ScreenShareConfig {
  defaultQuality: ScreenShareQuality;
  enableSimulcast: boolean;
  simulcastLayers: number;
  maxBitrate: {
    [ScreenShareQuality.LOW]: number;
    [ScreenShareQuality.MEDIUM]: number;
    [ScreenShareQuality.HIGH]: number;
  };
  scaleResolutionDownBy: {
    [ScreenShareQuality.LOW]: number;
    [ScreenShareQuality.MEDIUM]: number;
    [ScreenShareQuality.HIGH]: number;
  };
  enableContentHint: boolean;
  contentHint: 'motion' | 'detail' | 'text';
  maxFramerate: number;
  allowDynamicQuality: boolean;
  enableStatsPolling: boolean;
  statsPollInterval: number;
}

const DEFAULT_CONFIG: ScreenShareConfig = {
  defaultQuality: ScreenShareQuality.HIGH,
  enableSimulcast: true,
  simulcastLayers: 3,
  maxBitrate: {
    [ScreenShareQuality.LOW]: 500000,
    [ScreenShareQuality.MEDIUM]: 1500000,
    [ScreenShareQuality.HIGH]: 5000000,
  },
  scaleResolutionDownBy: {
    [ScreenShareQuality.LOW]: 4.0,
    [ScreenShareQuality.MEDIUM]: 2.0,
    [ScreenShareQuality.HIGH]: 1.0,
  },
  enableContentHint: true,
  contentHint: 'detail',
  maxFramerate: 30,
  allowDynamicQuality: true,
  enableStatsPolling: true,
  statsPollInterval: 2000,
};

class ScreenShareManager extends EventEmitter {
  private config: ScreenShareConfig;
  private producers: Map<string, ScreenShareProducerInfo> = new Map();
  private consumers: Map<string, ScreenShareConsumerInfo> = new Map();
  private userProducers: Map<string, Set<string>> = new Map();
  private roomProducers: Map<string, Set<string>> = new Map();
  private pollTimer: NodeJS.Timeout | null = null;
  private isRunning: boolean = false;

  constructor(customConfig?: Partial<ScreenShareConfig>) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...customConfig };
  }

  start(): void {
    if (this.isRunning) {
      return;
    }

    this.isRunning = true;

    if (this.config.enableStatsPolling) {
      this.pollTimer = setInterval(() => {
        this.pollProducerStats().catch((error) => {
          console.error('[ScreenShareManager] Error polling stats:', error);
        });
      }, this.config.statsPollInterval);
    }

    console.log('[ScreenShareManager] Started');
  }

  stop(): void {
    if (!this.isRunning) {
      return;
    }

    this.isRunning = false;

    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }

    console.log('[ScreenShareManager] Stopped');
  }

  registerScreenShareProducer(
    producer: Producer,
    userId: string,
    roomId: string,
    appData?: Record<string, unknown>
  ): ScreenShareProducerInfo {
    // Check if user already has a screen share producer
    const existingProducers = this.userProducers.get(userId);
    if (existingProducers && existingProducers.size > 0) {
      console.warn(`[ScreenShareManager] User ${userId} already has ${existingProducers.size} screen share producer(s)`);
    }

    // Determine initial quality
    let initialQuality = this.config.defaultQuality;
    const producerAppData = producer.appData as Record<string, unknown>;
    if (producerAppData && producerAppData.quality) {
      const requestedQuality = producerAppData.quality as ScreenShareQuality;
      if (Object.values(ScreenShareQuality).includes(requestedQuality)) {
        initialQuality = requestedQuality;
      }
    }

    const info: ScreenShareProducerInfo = {
      producerId: producer.id,
      userId,
      roomId,
      startedAt: Date.now(),
      quality: initialQuality,
      isPaused: producer.paused,
      appData: appData || {},
      originalRtpParameters: producer.rtpParameters,
      currentBitrate: 0,
      targetBitrate: this.config.maxBitrate[initialQuality],
    };

    this.producers.set(producer.id, info);

    // Track user and room producers
    if (!this.userProducers.has(userId)) {
      this.userProducers.set(userId, new Set());
    }
    this.userProducers.get(userId)!.add(producer.id);

    if (!this.roomProducers.has(roomId)) {
      this.roomProducers.set(roomId, new Set());
    }
    this.roomProducers.get(roomId)!.add(producer.id);

    console.log(
      `[ScreenShareManager] Registered screen share producer ${producer.id} ` +
      `for user ${userId} in room ${roomId} (quality: ${initialQuality})`
    );

    this.emit('screenShareStarted', {
      producerId: producer.id,
      userId,
      roomId,
      quality: initialQuality,
    });

    return info;
  }

  unregisterScreenShareProducer(producerId: string): void {
    const info = this.producers.get(producerId);
    if (!info) {
      return;
    }

    this.producers.delete(producerId);

    // Cleanup tracking
    this.userProducers.get(info.userId)?.delete(producerId);
    this.roomProducers.get(info.roomId)?.delete(producerId);

    // Also cleanup related consumers
    const consumersToRemove: string[] = [];
    for (const [consumerId, consumerInfo] of this.consumers) {
      if (consumerInfo.producerId === producerId) {
        consumersToRemove.push(consumerId);
      }
    }
    for (const consumerId of consumersToRemove) {
      this.consumers.delete(consumerId);
    }

    console.log(
      `[ScreenShareManager] Unregistered screen share producer ${producerId} ` +
      `for user ${info.userId} in room ${info.roomId}`
    );

    this.emit('screenShareStopped', {
      producerId,
      userId: info.userId,
      roomId: info.roomId,
    });
  }

  registerScreenShareConsumer(
    consumer: Consumer,
    userId: string,
    roomId: string,
    producerId: string
  ): ScreenShareConsumerInfo {
    const info: ScreenShareConsumerInfo = {
      consumerId: consumer.id,
      producerId,
      userId,
      roomId,
      startedAt: Date.now(),
      isPaused: consumer.paused,
    };

    this.consumers.set(consumer.id, info);

    console.log(
      `[ScreenShareManager] Registered screen share consumer ${consumer.id} ` +
      `for user ${userId} in room ${roomId} (producer: ${producerId})`
    );

    this.emit('consumerStarted', {
      consumerId: consumer.id,
      producerId,
      userId,
      roomId,
    });

    return info;
  }

  unregisterScreenShareConsumer(consumerId: string): void {
    const info = this.consumers.get(consumerId);
    if (!info) {
      return;
    }

    this.consumers.delete(consumerId);

    console.log(
      `[ScreenShareManager] Unregistered screen share consumer ${consumerId} ` +
      `for user ${info.userId} in room ${info.roomId}`
    );

    this.emit('consumerStopped', {
      consumerId,
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
    });
  }

  async setQuality(
    producerId: string,
    quality: ScreenShareQuality,
    producer: Producer
  ): Promise<void> {
    const info = this.producers.get(producerId);
    if (!info) {
      throw new Error(`Screen share producer ${producerId} not found`);
    }

    if (!this.config.allowDynamicQuality) {
      throw new Error('Dynamic quality changes are not allowed');
    }

    if (info.quality === quality) {
      return; // No change needed
    }

    const previousQuality = info.quality;
    info.quality = quality;
    info.targetBitrate = this.config.maxBitrate[quality];

    console.log(
      `[ScreenShareManager] Changed screen share producer ${producerId} quality ` +
      `from ${previousQuality} to ${quality}`
    );

    this.emit('qualityChanged', {
      producerId,
      userId: info.userId,
      roomId: info.roomId,
      previousQuality,
      newQuality: quality,
    });
  }

  async setPreferredLayers(
    consumerId: string,
    layers: { spatialLayer: number; temporalLayer: number },
    consumer: Consumer
  ): Promise<void> {
    const info = this.consumers.get(consumerId);
    if (!info) {
      throw new Error(`Screen share consumer ${consumerId} not found`);
    }

    if (!this.config.enableSimulcast) {
      throw new Error('Simulcast is not enabled for screen share');
    }

    info.preferredLayers = layers;

    await consumer.setPreferredLayers(layers);

    console.log(
      `[ScreenShareManager] Set preferred layers for consumer ${consumerId}: ` +
      `spatial=${layers.spatialLayer}, temporal=${layers.temporalLayer}`
    );

    this.emit('preferredLayersChanged', {
      consumerId,
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
      layers,
    });
  }

  getProducerInfo(producerId: string): ScreenShareProducerInfo | undefined {
    return this.producers.get(producerId);
  }

  getConsumerInfo(consumerId: string): ScreenShareConsumerInfo | undefined {
    return this.consumers.get(consumerId);
  }

  getUserScreenShareProducers(userId: string): ScreenShareProducerInfo[] {
    const producerIds = this.userProducers.get(userId);
    if (!producerIds) {
      return [];
    }

    const producers: ScreenShareProducerInfo[] = [];
    for (const producerId of producerIds) {
      const info = this.producers.get(producerId);
      if (info) {
        producers.push(info);
      }
    }
    return producers;
  }

  getRoomScreenShareProducers(roomId: string): ScreenShareProducerInfo[] {
    const producerIds = this.roomProducers.get(roomId);
    if (!producerIds) {
      return [];
    }

    const producers: ScreenShareProducerInfo[] = [];
    for (const producerId of producerIds) {
      const info = this.producers.get(producerId);
      if (info) {
        producers.push(info);
      }
    }
    return producers;
  }

  isUserScreenSharing(userId: string): boolean {
    const producerIds = this.userProducers.get(userId);
    return producerIds !== undefined && producerIds.size > 0;
  }

  hasRoomActiveScreenShare(roomId: string): boolean {
    const producers = this.getRoomScreenShareProducers(roomId);
    return producers.length > 0;
  }

  generateRtpEncodings(
    quality?: ScreenShareQuality
  ): RtpEncodingParameters[] {
    const encodings: RtpEncodingParameters[] = [];
    const targetQuality = quality || this.config.defaultQuality;

    if (this.config.enableSimulcast && this.config.simulcastLayers > 1) {
      for (let i = 0; i < this.config.simulcastLayers; i++) {
        // Calculate scale resolution down by for each layer
        // Layer 0: lowest quality (highest scale factor)
        // Layer N-1: highest quality (lowest scale factor)
        let scaleDownBy: number;
        
        if (i === 0) {
          scaleDownBy = this.config.scaleResolutionDownBy[ScreenShareQuality.LOW];
        } else if (i === this.config.simulcastLayers - 1) {
          scaleDownBy = this.config.scaleResolutionDownBy[targetQuality];
        } else {
          // Middle layers use medium quality
          scaleDownBy = this.config.scaleResolutionDownBy[ScreenShareQuality.MEDIUM];
        }

        const encoding: RtpEncodingParameters = {
          rid: `sq${i}`,
          scaleResolutionDownBy: scaleDownBy,
          maxBitrate: this.config.maxBitrate[
            i === 0 ? ScreenShareQuality.LOW :
            i === this.config.simulcastLayers - 1 ? targetQuality :
            ScreenShareQuality.MEDIUM
          ],
          maxFramerate: this.config.maxFramerate,
        };

        encodings.push(encoding);
      }
    } else {
      // Single layer
      encodings.push({
        scaleResolutionDownBy: this.config.scaleResolutionDownBy[targetQuality],
        maxBitrate: this.config.maxBitrate[targetQuality],
        maxFramerate: this.config.maxFramerate,
      });
    }

    return encodings;
  }

  private async pollProducerStats(): Promise<void> {
    // This would be implemented by polling producer stats from mediasoup
    // and updating the currentBitrate in ScreenShareProducerInfo
    
    // For now, we'll just emit an event for external polling
    this.emit('statsPoll', {
      producers: Array.from(this.producers.keys()),
      timestamp: Date.now(),
    });
  }

  updateProducerStats(
    producerId: string,
    currentBitrate: number
  ): void {
    const info = this.producers.get(producerId);
    if (!info) {
      return;
    }

    info.currentBitrate = currentBitrate;

    this.emit('producerStats', {
      producerId,
      userId: info.userId,
      roomId: info.roomId,
      currentBitrate,
      targetBitrate: info.targetBitrate,
    });
  }

  updateConfig(newConfig: Partial<ScreenShareConfig>): void {
    this.config = { ...this.config, ...newConfig };
    console.log('[ScreenShareManager] Config updated');
  }

  getConfig(): ScreenShareConfig {
    return { ...this.config };
  }

  cleanupUser(userId: string): void {
    const producerIds = this.userProducers.get(userId);
    if (producerIds) {
      for (const producerId of producerIds) {
        this.unregisterScreenShareProducer(producerId);
      }
      this.userProducers.delete(userId);
    }

    // Also cleanup consumers
    const consumerIdsToRemove: string[] = [];
    for (const [consumerId, info] of this.consumers) {
      if (info.userId === userId) {
        consumerIdsToRemove.push(consumerId);
      }
    }
    for (const consumerId of consumerIdsToRemove) {
      this.consumers.delete(consumerId);
    }

    console.log(`[ScreenShareManager] Cleaned up user ${userId}`);
  }

  cleanupRoom(roomId: string): void {
    const producerIds = this.roomProducers.get(roomId);
    if (producerIds) {
      for (const producerId of producerIds) {
        const info = this.producers.get(producerId);
        if (info) {
          this.unregisterScreenShareProducer(producerId);
        }
      }
      this.roomProducers.delete(roomId);
    }

    // Also cleanup consumers
    const consumerIdsToRemove: string[] = [];
    for (const [consumerId, info] of this.consumers) {
      if (info.roomId === roomId) {
        consumerIdsToRemove.push(consumerId);
      }
    }
    for (const consumerId of consumerIdsToRemove) {
      this.consumers.delete(consumerId);
    }

    console.log(`[ScreenShareManager] Cleaned up room ${roomId}`);
  }
}

export { ScreenShareManager, ScreenShareQuality, DEFAULT_CONFIG };
export type {
  ScreenShareConfig,
  ScreenShareProducerInfo,
  ScreenShareConsumerInfo,
};
