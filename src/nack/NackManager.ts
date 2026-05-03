import { EventEmitter } from 'events';
import { Producer, Consumer } from 'mediasoup/lib/types';
import { NackConfig } from '../types';

interface PacketLossEvent {
  producerId: string;
  consumerId: string;
  timestamp: number;
  ssrc: number;
  seq: number;
  count: number;
}

interface NackEvent {
  producerId: string;
  consumerId: string;
  timestamp: number;
  ssrc: number;
  packetsRequested: number;
  packetsRetransmitted: number;
}

interface NackStats {
  producerId: string;
  userId: string;
  roomId: string;
  kind: 'audio' | 'video';
  timestamp: number;
  packetsSent: number;
  packetsLost: number;
  packetsRetransmitted: number;
  nacksSent: number;
  nacksReceived: number;
  lossRate: number;
  retransmissionRate: number;
}

interface NackManagerConfig extends NackConfig {
  enableStatsPollInterval: number;
  maxStatsHistory: number;
  enableNackLogging: boolean;
  adaptiveNackThreshold: {
    enabled: boolean;
    lowLossThreshold: number;
    highLossThreshold: number;
    maxNacksIncrease: number;
  };
}

const DEFAULT_CONFIG: NackManagerConfig = {
  enabled: true,
  maxNacks: 5,
  nackInterval: 100,
  reorderingWindow: 128,
  enableStatsPollInterval: 1000,
  maxStatsHistory: 60,
  enableNackLogging: false,
  adaptiveNackThreshold: {
    enabled: true,
    lowLossThreshold: 0.01,
    highLossThreshold: 0.05,
    maxNacksIncrease: 3,
  },
};

class NackManager extends EventEmitter {
  private config: NackManagerConfig;
  private registeredProducers: Map<string, {
    producer: Producer;
    userId: string;
    roomId: string;
    history: NackStats[];
  }> = new Map();
  private registeredConsumers: Map<string, {
    consumer: Consumer;
    userId: string;
    roomId: string;
    producerId: string;
    history: NackStats[];
  }> = new Map();
  private pollTimer: NodeJS.Timeout | null = null;
  private isRunning: boolean = false;

  private packetLossEvents: PacketLossEvent[] = [];
  private nackEvents: NackEvent[] = [];

  constructor(customConfig?: Partial<NackManagerConfig>) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...customConfig };
  }

  start(): void {
    if (this.isRunning = true;
    this.pollTimer = setInterval(() => {
      this.pollStats().catch((error) => {
        console.error('[NackManager] Error polling stats:', error);
      });
    }, this.config.enableStatsPollInterval);

    console.log('[NackManager] Started with interval:', this.config.enableStatsPollInterval, 'ms');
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

    console.log('[NackManager] Stopped');
  }

  registerProducer(
    producer: Producer,
    userId: string,
    roomId: string
  ): void {
    this.registeredProducers.set(producer.id, {
      producer,
      userId,
      roomId,
      history: [],
    });

    console.log(`[NackManager] Registered producer: ${producer.id} for user: ${userId}`);
  }

  unregisterProducer(producerId: string): void {
    this.registeredProducers.delete(producerId);
    console.log(`[NackManager] Unregistered producer: ${producerId}`);
  }

  registerConsumer(
    consumer: Consumer,
    userId: string,
    roomId: string,
    producerId: string
  ): void {
    this.registeredConsumers.set(consumer.id, {
      consumer,
      userId,
      roomId,
      producerId,
      history: [],
    });

    console.log(`[NackManager] Registered consumer: ${consumer.id} for user: ${userId}`);
  }

  unregisterConsumer(consumerId: string): void {
    this.registeredConsumers.delete(consumerId);
    console.log(`[NackManager] Unregistered consumer: ${consumerId}`);
  }

  private async pollStats(): Promise<void> {
    // Poll producer stats
    for (const [producerId, info] of this.registeredProducers) {
      try {
        const stats = await info.producer.getStats();
        const nackStats = this.processProducerStats(stats, info);
        
        this.addProducerStats(producerId, nackStats);
        this.analyzeProducerStats(nackStats, info);
      } catch (error) {
        console.error(`[NackManager] Error getting producer stats for ${producerId}:`, error);
      }
    }

    // Poll consumer stats
    for (const [consumerId, info] of this.registeredConsumers) {
      try {
        const stats = await info.consumer.getStats();
        const nackStats = this.processConsumerStats(stats, info);
        
        this.addConsumerStats(consumerId, nackStats);
        this.analyzeConsumerStats(nackStats, info);
      } catch (error) {
        console.error(`[NackManager] Error getting consumer stats for ${consumerId}:`, error);
      }
    }
  }

  private processProducerStats(
    stats: unknown,
    info: { producerId: string; userId: string; roomId: string; producer: Producer }
  ): NackStats {
    const statsArray = stats as unknown[];
    const timestamp = Date.now();
    let packetsSent = 0;
    let packetsLost = 0;
    let packetsRetransmitted = 0;
    let nacksReceived = 0;
    let nacksSent = 0;
    let lossRate = 0;
    let retransmissionRate = 0;

    for (const stat of statsArray) {
      const s = stat as Record<string, unknown>;
      if (s.type === 'outbound-rtp') {
        packetsSent = (s.packetsSent as number) || 0;
        packetsLost = (s.packetsLost as number) || 0;
        nacksReceived = (s.nacksReceived as number) || 0;
        packetsRetransmitted = (s.packetsRetransmitted as number) || 0;
      }
    }

    const history = info.history;
    if (history.length > 0) {
      const lastStats = history[history.length - 1];
      const packetsSentDiff = packetsSent - lastStats.packetsSent;
      const packetsLostDiff = packetsLost - lastStats.packetsLost;
      const packetsRetransmittedDiff = packetsRetransmitted - lastStats.packetsRetransmitted;
      
      if (packetsSentDiff > 0) {
        lossRate = packetsLostDiff / packetsSentDiff;
      }
      
      if (packetsSentDiff + packetsLostDiff > 0) {
        retransmissionRate = packetsRetransmittedDiff / (packetsSentDiff + packetsLostDiff);
      }
    }

    return {
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
      kind: info.producer.kind,
      timestamp,
      packetsSent,
      packetsLost,
      packetsRetransmitted,
      nacksSent,
      nacksReceived,
      lossRate,
      retransmissionRate,
    };
  }

  private processConsumerStats(
    stats: unknown,
    info: { consumerId: string; userId: string; roomId: string; producerId: string; consumer: Consumer }
  ): NackStats {
    const statsArray = stats as unknown[];
    const timestamp = Date.now();
    let packetsSent = 0;
    let packetsLost = 0;
    let packetsRetransmitted = 0;
    let nacksSent = 0;
    let nacksReceived = 0;
    let lossRate = 0;
    let retransmissionRate = 0;

    for (const stat of statsArray) {
      const s = stat as Record<string, unknown>;
      if (s.type === 'inbound-rtp') {
        packetsSent = (s.packetsReceived as number) || 0;
        packetsLost = (s.packetsLost as number) || 0;
        nacksSent = (s.nacksSent as number) || 0;
      }
    }

    const history = info.history;
    if (history.length > 0) {
      const lastStats = history[history.length - 1];
      const packetsSentDiff = packetsSent - lastStats.packetsSent;
      const packetsLostDiff = packetsLost - lastStats.packetsLost;
      
      if (packetsSentDiff > 0) {
        lossRate = packetsLostDiff / packetsSentDiff;
      }
    }

    return {
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
      kind: info.consumer.kind,
      timestamp,
      packetsSent,
      packetsLost,
      packetsRetransmitted,
      nacksSent,
      nacksReceived,
      lossRate,
      retransmissionRate,
    };
  }

  private addProducerStats(producerId: string, stats: NackStats): void {
    const info = this.registeredProducers.get(producerId);
    if (!info) return;

    info.history.push(stats);
    
    while (info.history.length > this.config.maxStatsHistory) {
      info.history.shift();
    }
  }

  private addConsumerStats(consumerId: string, stats: NackStats): void {
    const info = this.registeredConsumers.get(consumerId);
    if (!info) return;

    info.history.push(stats);
    
    while (info.history.length > this.config.maxStatsHistory) {
      info.history.shift();
    }
  }

  private analyzeProducerStats(
    stats: NackStats,
    info: { producerId: string; userId: string; roomId: string }
  ): void {
    // Check for high loss rates
    if (stats.lossRate > 0) {
      this.emit('packetLoss', {
        producerId: info.producerId,
        userId: info.userId,
        roomId: info.roomId,
        stats,
      });

      // Log if enabled
      if (this.config.enableNackLogging && stats.lossRate > this.config.adaptiveNackThreshold.lowLossThreshold) {
        console.log(
          `[NackManager] Producer ${info.producerId} loss rate: ${(stats.lossRate * 100).toFixed(2)}%}, ` +
          `retransmitted: ${(stats.retransmissionRate * 100).toFixed(2)}%`
        );
      }

      // Check for severe conditions
      if (stats.lossRate > this.config.adaptiveNackThreshold.highLossThreshold) {
        this.emit('highPacketLoss', {
          producerId: info.producerId,
          userId: info.userId,
          roomId: info.roomId,
          lossRate: stats.lossRate,
        });
      }
    }

    // Emit stats update
    this.emit('producerNackStats', stats);
  }

  private analyzeConsumerStats(
    stats: NackStats,
    info: { consumerId: string; userId: string; roomId: string; producerId: string }
  ): void {
    // Check for high loss rates
    if (stats.lossRate > 0) {
      this.emit('consumerPacketLoss', {
        consumerId: info.consumerId,
        producerId: info.producerId,
        userId: info.userId,
        roomId: info.roomId,
        stats,
      });

      // Log if enabled
      if (this.config.enableNackLogging && stats.lossRate > this.config.adaptiveNackThreshold.lowLossThreshold) {
        console.log(
          `[NackManager] Consumer ${info.consumerId} loss rate: ${(stats.lossRate * 100).toFixed(2)}%`
        );
      }
    }

    // Emit stats update
    this.emit('consumerNackStats', stats);
  }

  getProducerStats(producerId: string): NackStats[] {
    const info = this.registeredProducers.get(producerId);
    return info ? [...info.history] : [];
  }

  getConsumerStats(consumerId: string): NackStats[] {
    const info = this.registeredConsumers.get(consumerId);
    return info ? [...info.history] : [];
  }

  getProducerLatestStats(producerId: string): NackStats | null {
    const info = this.registeredProducers.get(producerId);
    if (!info || info.history.length === 0) return null;
    return info.history[info.history.length - 1];
  }

  getConsumerLatestStats(consumerId: string): NackStats | null {
    const info = this.registeredConsumers.get(consumerId);
    if (!info || info.history.length === 0) return null;
    return info.history[info.history.length - 1];
  }

  getAverageProducerLossRate(producerId: string): number {
    const info = this.registeredProducers.get(producerId);
    if (!info || info.history.length === 0) return 0;
    
    const recentStats = info.history.slice(-10);
    const sum = recentStats.reduce((acc, stat) => acc + stat.lossRate, 0);
    return sum / recentStats.length;
  }

  getAverageConsumerLossRate(consumerId: string): number {
    const info = this.registeredConsumers.get(consumerId);
    if (!info || info.history.length === 0) return 0;
    
    const recentStats = info.history.slice(-10);
    const sum = recentStats.reduce((acc, stat) => acc + stat.lossRate, 0);
    return sum / recentStats.length;
  }

  updateConfig(newConfig: Partial<NackManagerConfig>): void {
    this.config = { ...this.config, ...newConfig };
    console.log('[NackManager] Config updated');
  }

  getConfig(): NackManagerConfig {
    return { ...this.config };
  }

  enableLogging(enabled: boolean): void {
    this.config.enableNackLogging = enabled;
    console.log(`[NackManager] Logging ${enabled ? 'enabled' : 'disabled'}`);
  }

  cleanupUser(userId: string): void {
    // Cleanup producers
    for (const [producerId, info] of this.registeredProducers) {
      if (info.userId === userId) {
        this.registeredProducers.delete(producerId);
      }
    }
    
    // Cleanup consumers
    for (const [consumerId, info] of this.registeredConsumers) {
      if (info.userId === userId) {
        this.registeredConsumers.delete(consumerId);
      }
    }
    
    console.log(`[NackManager] Cleaned up user ${userId}`);
  }

  cleanupRoom(roomId: string): void {
    // Cleanup producers
    for (const [producerId, info] of this.registeredProducers) {
      if (info.roomId === roomId) {
        this.registeredProducers.delete(producerId);
      }
    }
    
    // Cleanup consumers
    for (const [consumerId, info] of this.registeredConsumers) {
      if (info.roomId === roomId) {
        this.registeredConsumers.delete(consumerId);
      }
    }
    
    console.log(`[NackManager] Cleaned up room ${roomId}`);
  }
}

export { NackManager, DEFAULT_CONFIG };
export type {
  NackManagerConfig,
  NackStats,
  PacketLossEvent,
  NackEvent,
};
