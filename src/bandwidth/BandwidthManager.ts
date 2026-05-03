import { EventEmitter } from 'events';
import { Transport, Producer, Consumer } from 'mediasoup/lib/types';
import { BandwidthEstimate, CongestionControlConfig, MediaStats } from '../types';

export enum CongestionState {
  NORMAL = 'normal',
  WARNING = 'warning',
  CONGESTED = 'congested',
  SEVERE = 'severe',
}

interface TransportStats {
  transportId: string;
  userId: string;
  roomId: string;
  timestamp: number;
  bytesSent: number;
  bytesReceived: number;
  packetsSent: number;
  packetsReceived: number;
  packetsLost: number;
  rtt: number;
  bitrateSent: number;
  bitrateReceived: number;
}

interface ProducerStats {
  producerId: string;
  userId: string;
  roomId: string;
  kind: 'audio' | 'video';
  timestamp: number;
  bytesSent: number;
  packetsSent: number;
  packetsLost: number;
  rtt: number;
  bitrate: number;
  score: number;
}

interface ConsumerStats {
  consumerId: string;
  producerId: string;
  userId: string;
  roomId: string;
  kind: 'audio' | 'video';
  timestamp: number;
  bytesReceived: number;
  packetsReceived: number;
  packetsLost: number;
  bitrate: number;
  score: number;
}

interface UserNetworkStatus {
  userId: string;
  congestionState: CongestionState;
  lastStateChange: number;
  currentBitrate: number;
  targetBitrate: number;
  availableBitrate: number;
  lossRate: number;
  rtt: number;
  jitter: number;
}

interface BandwidthManagerConfig {
  pollInterval: number;
  minBitrate: number;
  maxBitrate: number;
  initialBitrate: number;
  smoothingFactor: number;
  congestionThresholds: {
    warning: {
      lossRate: number;
      rtt: number;
    };
    congested: {
      lossRate: number;
      rtt: number;
    };
    severe: {
      lossRate: number;
      rtt: number;
    };
    // Hysteresis thresholds to prevent oscillation
    // When IMPROVING, network must be better than these to upgrade state
    hysteresis: {
      warningToNormal: {
        lossRate: number;
        rtt: number;
      };
      congestedToWarning: {
        lossRate: number;
        rtt: number;
      };
      severeToCongested: {
        lossRate: number;
        rtt: number;
      };
    };
  };
  bitrateAdjustment: {
    increaseStep: number;
    decreaseStep: number;
    maxIncreaseRatio: number;
    // Minimum time in state before allowing increase (prevents rapid oscillation)
    minTimeInStateBeforeIncrease: number;
    minTimeInStateBeforeDecrease: number;
  };
}

const DEFAULT_CONFIG: BandwidthManagerConfig = {
  pollInterval: 1000,
  minBitrate: 100000,
  maxBitrate: 5000000,
  initialBitrate: 300000,
  smoothingFactor: 0.3,
  congestionThresholds: {
    warning: {
      lossRate: 0.01,  // 1%
      rtt: 200,          // 200ms
    },
    congested: {
      lossRate: 0.05,    // 5%
      rtt: 500,            // 500ms
    },
    severe: {
      lossRate: 0.10,      // 10%
      rtt: 1000,             // 1000ms
    },
    // Hysteresis thresholds - more strict when IMPROVING to prevent oscillation
    // Network must be significantly better before upgrading state
    hysteresis: {
      warningToNormal: {
        lossRate: 0.003,  // 0.3% - much better than warning threshold
        rtt: 100,          // 100ms
      },
      congestedToWarning: {
        lossRate: 0.02,     // 2% - better than congested threshold
        rtt: 300,            // 300ms
      },
      severeToCongested: {
        lossRate: 0.07,      // 7% - better than severe threshold
        rtt: 700,             // 700ms
      },
    },
  },
  bitrateAdjustment: {
    increaseStep: 50000,      // 50kbps per increase (more conservative)
    decreaseStep: 200000,        // 200kbps per decrease (more aggressive)
    maxIncreaseRatio: 1.05,      // Max 5% increase per step (prevents spikes)
    minTimeInStateBeforeIncrease: 5000,  // 5 seconds in state before allowing increase
    minTimeInStateBeforeDecrease: 1000,    // 1 second before allowing decrease (faster reaction to congestion)
  },
};

class BandwidthManager extends EventEmitter {
  private config: BandwidthManagerConfig;
  private userNetworkStatus: Map<string, UserNetworkStatus> = new Map();
  private transportStatsHistory: Map<string, TransportStats[]> = new Map();
  private producerStatsHistory: Map<string, ProducerStats[]> = new Map();
  private consumerStatsHistory: Map<string, ConsumerStats[]> = new Map();
  private pollTimer: NodeJS.Timeout | null = null;
  private isRunning: boolean = false;

  private registeredTransports: Map<string, {
    transport: Transport;
    userId: string;
    roomId: string;
    type: 'send' | 'recv';
  }> = new Map();

  private registeredProducers: Map<string, {
    producer: Producer;
    userId: string;
    roomId: string;
  }> = new Map();

  private registeredConsumers: Map<string, {
    consumer: Consumer;
    userId: string;
    roomId: string;
    producerId: string;
  }> = new Map();

  constructor(customConfig?: Partial<BandwidthManagerConfig>) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...customConfig };
  }

  start(): void {
    if (this.isRunning) {
      return;
    }

    this.isRunning = true;
    this.pollTimer = setInterval(() => {
      this.pollStats().catch((error) => {
        console.error('[BandwidthManager] Error polling stats:', error);
      });
    }, this.config.pollInterval);

    console.log('[BandwidthManager] Started with interval:', this.config.pollInterval, 'ms');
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

    console.log('[BandwidthManager] Stopped');
  }

  registerTransport(
    transport: Transport,
    userId: string,
    roomId: string,
    type: 'send' | 'recv'
  ): void {
    this.registeredTransports.set(transport.id, {
      transport,
      userId,
      roomId,
      type,
    });

    this.getUserNetworkStatus(userId);
    console.log(`[BandwidthManager] Registered ${type} transport: ${transport.id} for user: ${userId}`);
  }

  unregisterTransport(transportId: string): void {
    const info = this.registeredTransports.get(transportId);
    if (info) {
      this.registeredTransports.delete(transportId);
      console.log(`[BandwidthManager] Unregistered transport: ${transportId}`);
    }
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
    });

    console.log(`[BandwidthManager] Registered producer: ${producer.id} for user: ${userId}`);
  }

  unregisterProducer(producerId: string): void {
    this.registeredProducers.delete(producerId);
    console.log(`[BandwidthManager] Unregistered producer: ${producerId}`);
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
    });

    console.log(`[BandwidthManager] Registered consumer: ${consumer.id} for user: ${userId}`);
  }

  unregisterConsumer(consumerId: string): void {
    this.registeredConsumers.delete(consumerId);
    console.log(`[BandwidthManager] Unregistered consumer: ${consumerId}`);
  }

  private async pollStats(): Promise<void> {
    // Poll transport stats
    for (const [transportId, info] of this.registeredTransports) {
      try {
        const stats = await info.transport.getStats();
        const transportStats = this.processTransportStats(stats, info);
        
        this.addTransportStats(transportId, transportStats);
        this.analyzeTransportStats(info.userId, transportStats);
      } catch (error) {
        console.error(`[BandwidthManager] Error getting transport stats for ${transportId}:`, error);
      }
    }

    // Poll producer stats
    for (const [producerId, info] of this.registeredProducers) {
      try {
        const stats = await info.producer.getStats();
        const producerStats = this.processProducerStats(stats, info);
        
        this.addProducerStats(producerId, producerStats);
        this.analyzeProducerStats(info.userId, producerStats);
      } catch (error) {
        console.error(`[BandwidthManager] Error getting producer stats for ${producerId}:`, error);
      }
    }

    // Poll consumer stats
    for (const [consumerId, info] of this.registeredConsumers) {
      try {
        const stats = await info.consumer.getStats();
        const consumerStats = this.processConsumerStats(stats, info);
        
        this.addConsumerStats(consumerId, consumerStats);
        this.analyzeConsumerStats(info.userId, consumerStats);
      } catch (error) {
        console.error(`[BandwidthManager] Error getting consumer stats for ${consumerId}:`, error);
      }
    }
  }

  private processTransportStats(
    stats: unknown,
    info: { transportId: string; userId: string; roomId: string; type: 'send' | 'recv' }
  ): TransportStats {
    const statsArray = stats as unknown[];
    const timestamp = Date.now();
    let bytesSent = 0;
    let bytesReceived = 0;
    let packetsSent = 0;
    let packetsReceived = 0;
    let packetsLost = 0;
    let rtt = 0;
    let bitrateSent = 0;
    let bitrateReceived = 0;

    for (const stat of statsArray) {
      const s = stat as Record<string, unknown>;
      if (s.type === 'transport') {
        bytesSent = (s.bytesSent as number) || 0;
        bytesReceived = (s.bytesReceived as number) || 0;
        packetsSent = (s.packetsSent as number) || 0;
        packetsReceived = (s.packetsReceived as number) || 0;
        packetsLost = (s.packetsLost as number) || 0;
        rtt = (s.rtt as number) || 0;
      }
    }

    const history = this.transportStatsHistory.get(info.transportId) || [];
    if (history.length > 0) {
      const lastStats = history[history.length - 1];
      const timeDiff = (timestamp - lastStats.timestamp) / 1000;
      
      if (timeDiff > 0) {
        bitrateSent = ((bytesSent - lastStats.bytesSent) * 8) / timeDiff;
        bitrateReceived = ((bytesReceived - lastStats.bytesReceived) * 8) / timeDiff;
      }
    }

    return {
      transportId: info.transportId,
      userId: info.userId,
      roomId: info.roomId,
      timestamp,
      bytesSent,
      bytesReceived,
      packetsSent,
      packetsReceived,
      packetsLost,
      rtt,
      bitrateSent,
      bitrateReceived,
    };
  }

  private processProducerStats(
    stats: unknown,
    info: { producerId: string; userId: string; roomId: string }
  ): ProducerStats {
    const statsArray = stats as unknown[];
    const timestamp = Date.now();
    let bytesSent = 0;
    let packetsSent = 0;
    let packetsLost = 0;
    let rtt = 0;
    let bitrate = 0;
    let score = 10;
    let kind: 'audio' | 'video' = 'video';

    const producerInfo = this.registeredProducers.get(info.producerId);
    if (producerInfo) {
      kind = producerInfo.producer.kind;
    }

    for (const stat of statsArray) {
      const s = stat as Record<string, unknown>;
      if (s.type === 'outbound-rtp') {
        bytesSent = (s.bytesSent as number) || 0;
        packetsSent = (s.packetsSent as number) || 0;
        packetsLost = (s.packetsLost as number) || 0;
        rtt = (s.roundTripTime as number) || 0;
        
        // Score from media stats
        const targetBitrate = (s.targetBitrate as number) || 0;
        if (targetBitrate > 0) {
          score = 10;
        }
      }
    }

    const history = this.producerStatsHistory.get(info.producerId) || [];
    if (history.length > 0) {
      const lastStats = history[history.length - 1];
      const timeDiff = (timestamp - lastStats.timestamp) / 1000;
      
      if (timeDiff > 0) {
        bitrate = ((bytesSent - lastStats.bytesSent) * 8) / timeDiff;
      }
    }

    return {
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
      kind,
      timestamp,
      bytesSent,
      packetsSent,
      packetsLost,
      rtt,
      bitrate,
      score,
    };
  }

  private processConsumerStats(
    stats: unknown,
    info: { consumerId: string; userId: string; roomId: string; producerId: string }
  ): ConsumerStats {
    const statsArray = stats as unknown[];
    const timestamp = Date.now();
    let bytesReceived = 0;
    let packetsReceived = 0;
    let packetsLost = 0;
    let bitrate = 0;
    let score = 10;
    let kind: 'audio' | 'video' = 'video';

    const consumerInfo = this.registeredConsumers.get(info.consumerId);
    if (consumerInfo) {
      kind = consumerInfo.consumer.kind;
    }

    for (const stat of statsArray) {
      const s = stat as Record<string, unknown>;
      if (s.type === 'inbound-rtp') {
        bytesReceived = (s.bytesReceived as number) || 0;
        packetsReceived = (s.packetsReceived as number) || 0;
        packetsLost = (s.packetsLost as number) || 0;
        
        // Score from media stats
        const jitter = (s.jitter as number) || 0;
        if (jitter > 0.1) {
          score = Math.max(1, 10 - jitter * 10);
        }
      }
    }

    const history = this.consumerStatsHistory.get(info.consumerId) || [];
    if (history.length > 0) {
      const lastStats = history[history.length - 1];
      const timeDiff = (timestamp - lastStats.timestamp) / 1000;
      
      if (timeDiff > 0) {
        bitrate = ((bytesReceived - lastStats.bytesReceived) * 8) / timeDiff;
      }
    }

    return {
      consumerId: info.consumerId,
      producerId: info.producerId,
      userId: info.userId,
      roomId: info.roomId,
      kind,
      timestamp,
      bytesReceived,
      packetsReceived,
      packetsLost,
      bitrate,
      score,
    };
  }

  private addTransportStats(transportId: string, stats: TransportStats): void {
    let history = this.transportStatsHistory.get(transportId);
    if (!history) {
      history = [];
      this.transportStatsHistory.set(transportId, history);
    }
    
    history.push(stats);
    
    // Keep only last 60 seconds of stats
    const cutoffTime = Date.now() - 60000;
    while (history.length > 0 && history[0].timestamp < cutoffTime) {
      history.shift();
    }
  }

  private addProducerStats(producerId: string, stats: ProducerStats): void {
    let history = this.producerStatsHistory.get(producerId);
    if (!history) {
      history = [];
      this.producerStatsHistory.set(producerId, history);
    }
    
    history.push(stats);
    
    const cutoffTime = Date.now() - 60000;
    while (history.length > 0 && history[0].timestamp < cutoffTime) {
      history.shift();
    }
  }

  private addConsumerStats(consumerId: string, stats: ConsumerStats): void {
    let history = this.consumerStatsHistory.get(consumerId);
    if (!history) {
      history = [];
      this.consumerStatsHistory.set(consumerId, history);
    }
    
    history.push(stats);
    
    const cutoffTime = Date.now() - 60000;
    while (history.length > 0 && history[0].timestamp < cutoffTime) {
      history.shift();
    }
  }

  private analyzeTransportStats(userId: string, stats: TransportStats): void {
    // Get actual reference to modify
    const status = this.userNetworkStatus.get(userId);
    if (!status) {
      // Initialize if not exists
      this.getUserNetworkStatus(userId);
      return;
    }
    
    // Apply weighted moving average for bitrate
    const rawBitrate = stats.bitrateReceived;
    if (rawBitrate > 0) {
      if (status.currentBitrate === this.config.initialBitrate) {
        // First valid measurement - use directly
        status.currentBitrate = rawBitrate;
      } else {
        // Apply EWMA smoothing
        // smoothed = alpha * new + (1 - alpha) * old
        status.currentBitrate = 
          this.config.smoothingFactor * rawBitrate + 
          (1 - this.config.smoothingFactor) * status.currentBitrate;
      }
    }
    
    // Calculate loss rate with smoothing
    if (stats.packetsReceived > 0) {
      const rawLossRate = stats.packetsLost / (stats.packetsReceived + stats.packetsLost);
      if (status.lossRate === 0 && rawLossRate > 0) {
        // First loss measurement
        status.lossRate = rawLossRate;
      } else if (rawLossRate > 0 || status.lossRate > 0) {
        // Apply smoothing for loss rate
        status.lossRate = 
          this.config.smoothingFactor * rawLossRate + 
          (1 - this.config.smoothingFactor) * status.lossRate;
      }
    }
    
    // Update RTT with smoothing
    if (stats.rtt > 0) {
      if (status.rtt === 0) {
        status.rtt = stats.rtt;
      } else {
        status.rtt = 
          this.config.smoothingFactor * stats.rtt + 
          (1 - this.config.smoothingFactor) * status.rtt;
      }
    }
    
    // Calculate time in current state
    const timeInState = Date.now() - status.lastStateChange;
    
    // Determine congestion state with hysteresis
    const newState = this.determineCongestionState(
      status.lossRate, 
      status.rtt,
      status.congestionState
    );
    
    // Check if state has changed
    if (newState !== status.congestionState) {
      const previousState = status.congestionState;
      status.congestionState = newState;
      status.lastStateChange = Date.now();
      
      console.log(`[BandwidthManager] User ${userId} congestion state changed from ${previousState} to ${newState}`);
      
      this.emit('congestionStateChanged', {
        userId,
        previousState,
        newState,
      });
      
      // Reset time in state for the new state
      const newTimeInState = 0;
      
      // Always call adjustBitrate on state change
      this.adjustBitrate(userId, newState, newTimeInState);
    } else {
      // State hasn't changed, but we may still need to adjust bitrate
      // e.g., gradually increase in NORMAL state, or check if it's time to decrease
      this.adjustBitrate(userId, status.congestionState, timeInState);
    }
  }

  private analyzeProducerStats(userId: string, stats: ProducerStats): void {
    this.emit('producerStats', stats);
  }

  private analyzeConsumerStats(userId: string, stats: ConsumerStats): void {
    this.emit('consumerStats', stats);
  }

  private determineCongestionState(
    lossRate: number, 
    rtt: number, 
    currentState: CongestionState
  ): CongestionState {
    const thresholds = this.config.congestionThresholds;
    const hysteresis = thresholds.hysteresis;
    
    if (lossRate >= thresholds.severe.lossRate || rtt >= thresholds.severe.rtt) {
      return CongestionState.SEVERE;
    }
    
    if (lossRate >= thresholds.congested.lossRate || rtt >= thresholds.congested.rtt) {
      if (currentState === CongestionState.NORMAL || currentState === CongestionState.WARNING) {
        return CongestionState.CONGESTED;
      }
    }
    
    if (lossRate >= thresholds.warning.lossRate || rtt >= thresholds.warning.rtt) {
      if (currentState === CongestionState.NORMAL) {
        return CongestionState.WARNING;
      }
    }
    
    if (currentState === CongestionState.SEVERE) {
      if (lossRate < hysteresis.severeToCongested.lossRate && 
          rtt < hysteresis.severeToCongested.rtt) {
        if (lossRate < hysteresis.congestedToWarning.lossRate && 
            rtt < hysteresis.congestedToWarning.rtt) {
          if (lossRate < hysteresis.warningToNormal.lossRate && 
              rtt < hysteresis.warningToNormal.rtt) {
            return CongestionState.NORMAL;
          }
          return CongestionState.WARNING;
        }
        return CongestionState.CONGESTED;
      }
      return CongestionState.SEVERE;
    }
    
    if (currentState === CongestionState.CONGESTED) {
      if (lossRate < hysteresis.congestedToWarning.lossRate && 
          rtt < hysteresis.congestedToWarning.rtt) {
        if (lossRate < hysteresis.warningToNormal.lossRate && 
            rtt < hysteresis.warningToNormal.rtt) {
          return CongestionState.NORMAL;
        }
        return CongestionState.WARNING;
      }
      return CongestionState.CONGESTED;
    }
    
    if (currentState === CongestionState.WARNING) {
      if (lossRate < hysteresis.warningToNormal.lossRate && 
          rtt < hysteresis.warningToNormal.rtt) {
        return CongestionState.NORMAL;
      }
      return CongestionState.WARNING;
    }
    
    return CongestionState.NORMAL;
  }

  private adjustBitrate(
    userId: string, 
    state: CongestionState,
    timeInState: number
  ): void {
    const status = this.userNetworkStatus.get(userId);
    if (!status) {
      console.warn(`[BandwidthManager] adjustBitrate: User ${userId} not found in status map`);
      return;
    }

    const adjustment = this.config.bitrateAdjustment;
    const previousTarget = status.targetBitrate;
    let shouldAdjust = false;
    let isImproving = false;
    
    switch (state) {
      case CongestionState.NORMAL:
        // Only increase if we've been in NORMAL state long enough
        if (timeInState >= adjustment.minTimeInStateBeforeIncrease) {
          const maxIncrease = status.targetBitrate * adjustment.maxIncreaseRatio;
          const newTarget = Math.min(
            this.config.maxBitrate,
            Math.min(maxIncrease, status.targetBitrate + adjustment.increaseStep)
          );
          if (newTarget > status.targetBitrate) {
            status.targetBitrate = newTarget;
            shouldAdjust = true;
            isImproving = true;
          }
        }
        break;
        
      case CongestionState.WARNING:
        // Can decrease, but check minimum time
        if (timeInState >= adjustment.minTimeInStateBeforeDecrease) {
          const newTarget = Math.max(
            this.config.minBitrate,
            status.targetBitrate - adjustment.decreaseStep / 2
          );
          if (newTarget < status.targetBitrate) {
            status.targetBitrate = newTarget;
            shouldAdjust = true;
          }
        }
        break;
        
      case CongestionState.CONGESTED:
        // Immediate decrease without waiting
        const newTargetCongested = Math.max(
          this.config.minBitrate,
          status.targetBitrate - adjustment.decreaseStep
        );
        if (newTargetCongested < status.targetBitrate) {
          status.targetBitrate = newTargetCongested;
          shouldAdjust = true;
        }
        break;
        
      case CongestionState.SEVERE:
        // Immediate drop to minimum
        if (status.targetBitrate > this.config.minBitrate) {
          status.targetBitrate = this.config.minBitrate;
          shouldAdjust = true;
        }
        break;
    }
    
    status.availableBitrate = status.targetBitrate;
    
    if (shouldAdjust) {
      console.log(
        `[BandwidthManager] User ${userId} target bitrate adjusted: ` +
        `${previousTarget} -> ${status.targetBitrate} (state: ${state}, ` +
        `timeInState: ${Math.round(timeInState)}ms)`
      );
      
      this.emit('bitrateAdjusted', {
        userId,
        state,
        previousBitrate: status.currentBitrate,
        newTargetBitrate: status.targetBitrate,
        isImproving,
      });
      
      const bandwidthEstimate: BandwidthEstimate = {
        userId,
        timestamp: Date.now(),
        uplinkBitrate: status.currentBitrate,
        downlinkBitrate: status.currentBitrate,
        availableBitrate: status.availableBitrate,
      };
      
      this.emit('bandwidthEstimate', bandwidthEstimate);
    }
  }

  getUserNetworkStatus(userId: string): UserNetworkStatus {
    let status = this.userNetworkStatus.get(userId);
    if (!status) {
      status = {
        userId,
        congestionState: CongestionState.NORMAL,
        lastStateChange: Date.now(),
        currentBitrate: this.config.initialBitrate,
        targetBitrate: this.config.initialBitrate,
        availableBitrate: this.config.initialBitrate,
        lossRate: 0,
        rtt: 0,
        jitter: 0,
      };
      this.userNetworkStatus.set(userId, status);
    }
    return { ...status };
  }

  getBandwidthEstimate(userId: string): BandwidthEstimate {
    const status = this.getUserNetworkStatus(userId);
    return {
      userId,
      timestamp: Date.now(),
      uplinkBitrate: status.currentBitrate,
      downlinkBitrate: status.currentBitrate,
      availableBitrate: status.availableBitrate,
    };
  }

  getTransportStats(transportId: string): TransportStats[] {
    return this.transportStatsHistory.get(transportId) || [];
  }

  getProducerStats(producerId: string): ProducerStats[] {
    return this.producerStatsHistory.get(producerId) || [];
  }

  getConsumerStats(consumerId: string): ConsumerStats[] {
    return this.consumerStatsHistory.get(consumerId) || [];
  }

  setTargetBitrate(userId: string, bitrate: number): void {
    const status = this.getUserNetworkStatus(userId);
    const clampedBitrate = Math.max(
      this.config.minBitrate,
      Math.min(this.config.maxBitrate, bitrate)
    );
    
    status.targetBitrate = clampedBitrate;
    status.availableBitrate = clampedBitrate;
    
    console.log(`[BandwidthManager] Set target bitrate for user ${userId}: ${clampedBitrate} bps`);
  }

  updateConfig(newConfig: Partial<BandwidthManagerConfig>): void {
    this.config = { ...this.config, ...newConfig };
    console.log('[BandwidthManager] Config updated');
  }

  getConfig(): BandwidthManagerConfig {
    return { ...this.config };
  }

  cleanupUser(userId: string): void {
    this.userNetworkStatus.delete(userId);
    
    // Cleanup related stats
    for (const [transportId, info] of this.registeredTransports) {
      if (info.userId === userId) {
        this.transportStatsHistory.delete(transportId);
      }
    }
    
    for (const [producerId, info] of this.registeredProducers) {
      if (info.userId === userId) {
        this.producerStatsHistory.delete(producerId);
      }
    }
    
    for (const [consumerId, info] of this.registeredConsumers) {
      if (info.userId === userId) {
        this.consumerStatsHistory.delete(consumerId);
      }
    }
    
    console.log(`[BandwidthManager] Cleaned up user ${userId}`);
  }
}

export { BandwidthManager, CongestionState, DEFAULT_CONFIG };
export type {
  BandwidthManagerConfig,
  UserNetworkStatus,
  TransportStats,
  ProducerStats,
  ConsumerStats,
};
