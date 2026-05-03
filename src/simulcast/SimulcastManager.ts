import { EventEmitter } from 'events';
import { Consumer, Producer } from 'mediasoup/lib/types';
import { SimulcastLayer, BandwidthEstimate } from '../types';

export enum LayerSelectionStrategy {
  FIXED = 'fixed',
  DYNAMIC = 'dynamic',
  ADAPTIVE = 'adaptive',
  LOWEST = 'lowest',
  HIGHEST = 'highest',
}

interface ConsumerLayerInfo {
  consumerId: string;
  userId: string;
  producerId: string;
  currentLayer: SimulcastLayer | null;
  preferredLayer: SimulcastLayer | null;
  availableLayers: SimulcastLayer[];
}

interface ProducerSimulcastInfo {
  producerId: string;
  userId: string;
  kind: 'audio' | 'video';
  spatialLayers: number;
  temporalLayers: number;
  currentActiveLayers: SimulcastLayer[];
}

interface SimulcastConfig {
  strategy: LayerSelectionStrategy;
  defaultPreferredLayer: SimulcastLayer;
  bitrateThresholds: {
    low: number;
    medium: number;
    high: number;
  };
  enableTemporalLayerSwitching: boolean;
  enableSpatialLayerSwitching: boolean;
}

const DEFAULT_CONFIG: SimulcastConfig = {
  strategy: LayerSelectionStrategy.ADAPTIVE,
  defaultPreferredLayer: { spatialLayer: 0, temporalLayer: 0 },
  bitrateThresholds: {
    low: 300000,
    medium: 800000,
    high: 2000000,
  },
  enableTemporalLayerSwitching: true,
  enableSpatialLayerSwitching: true,
};

class SimulcastManager extends EventEmitter {
  private config: SimulcastConfig;
  private consumerLayers: Map<string, ConsumerLayerInfo> = new Map();
  private producerInfo: Map<string, ProducerSimulcastInfo> = new Map();
  private userBandwidthEstimates: Map<string, BandwidthEstimate> = new Map();

  constructor(customConfig?: Partial<SimulcastConfig>) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...customConfig };
  }

  updateConfig(newConfig: Partial<SimulcastConfig>): void {
    this.config = { ...this.config, ...newConfig };
    this.emit('configUpdated', this.config);
  }

  getConfig(): SimulcastConfig {
    return { ...this.config };
  }

  registerProducer(
    producer: Producer,
    userId: string,
    spatialLayers: number = 3,
    temporalLayers: number = 3
  ): void {
    const info: ProducerSimulcastInfo = {
      producerId: producer.id,
      userId,
      kind: producer.kind,
      spatialLayers,
      temporalLayers,
      currentActiveLayers: this.generateAllLayers(spatialLayers, temporalLayers),
    };

    this.producerInfo.set(producer.id, info);
    console.log(`[SimulcastManager] Registered producer: ${producer.id}, spatial: ${spatialLayers}, temporal: ${temporalLayers}`);

    this.emit('producerRegistered', info);
  }

  unregisterProducer(producerId: string): void {
    this.producerInfo.delete(producerId);
    console.log(`[SimulcastManager] Unregistered producer: ${producerId}`);

    // Also remove related consumer layers
    for (const [consumerId, info] of this.consumerLayers) {
      if (info.producerId === producerId) {
        this.consumerLayers.delete(consumerId);
      }
    }

    this.emit('producerUnregistered', producerId);
  }

  registerConsumer(
    consumer: Consumer,
    userId: string,
    producerId: string
  ): void {
    const producerInfo = this.producerInfo.get(producerId);
    if (!producerInfo) {
      console.warn(`[SimulcastManager] Producer ${producerId} not found when registering consumer`);
      return;
    }

    const info: ConsumerLayerInfo = {
      consumerId: consumer.id,
      userId,
      producerId,
      currentLayer: null,
      preferredLayer: null,
      availableLayers: producerInfo.currentActiveLayers,
    };

    this.consumerLayers.set(consumer.id, info);
    console.log(`[SimulcastManager] Registered consumer: ${consumer.id} for producer: ${producerId}`);

    this.emit('consumerRegistered', info);
  }

  unregisterConsumer(consumerId: string): void {
    this.consumerLayers.delete(consumerId);
    console.log(`[SimulcastManager] Unregistered consumer: ${consumerId}`);
    this.emit('consumerUnregistered', consumerId);
  }

  updateConsumerLayers(consumerId: string, layers: SimulcastLayer | null): void {
    const info = this.consumerLayers.get(consumerId);
    if (!info) {
      return;
    }

    info.currentLayer = layers;
    this.emit('layersChanged', {
      consumerId,
      userId: info.userId,
      producerId: info.producerId,
      layer: layers,
    });
  }

  async setPreferredLayer(
    consumer: Consumer,
    layer: SimulcastLayer
  ): Promise<void> {
    const info = this.consumerLayers.get(consumer.id);
    if (!info) {
      throw new Error(`Consumer ${consumer.id} not registered`);
    }

    const producerInfo = this.producerInfo.get(info.producerId);
    if (!producerInfo) {
      throw new Error(`Producer ${info.producerId} not found`);
    }

    // Validate the layer is available
    if (!this.isLayerAvailable(layer, producerInfo)) {
      console.warn(`[SimulcastManager] Layer ${JSON.stringify(layer)} not available, using closest available`);
      layer = this.getClosestAvailableLayer(layer, producerInfo);
    }

    // Check if this is actually a layer change
    const isLayerChange = 
      info.currentLayer === null ||
      info.currentLayer.spatialLayer !== layer.spatialLayer ||
      info.currentLayer.temporalLayer !== layer.temporalLayer;

    // Update preferred layer
    info.preferredLayer = layer;

    // If consumer supports simulcast, set the preferred layers
    if (consumer.paused) {
      console.log(`[SimulcastManager] Consumer is paused, setting preferred layer for resume`);
    } else {
      try {
        await consumer.setPreferredLayers({
          spatialLayer: layer.spatialLayer,
          temporalLayer: layer.temporalLayer,
        });
        
        const previousLayer = info.currentLayer;
        info.currentLayer = layer;
        console.log(`[SimulcastManager] Set preferred layer for consumer ${consumer.id}: ${JSON.stringify(layer)}`);
        
        // CRITICAL FIX: When switching to a HIGHER spatial layer, we MUST request a key frame (PLI)
        // Otherwise, the decoder cannot decode the new layer until the next natural key frame
        if (isLayerChange && previousLayer !== null) {
          const isSpatialUpgrade = layer.spatialLayer > previousLayer.spatialLayer;
          const isAnySpatialChange = layer.spatialLayer !== previousLayer.spatialLayer;
          
          if (isSpatialUpgrade || isAnySpatialChange) {
            console.log(
              `[SimulcastManager] Spatial layer change detected (${previousLayer.spatialLayer} -> ${layer.spatialLayer}), ` +
              `requesting key frame via PLI for consumer ${consumer.id}`
            );
            
            // Request key frame using PLI (Picture Loss Indication)
            try {
              await consumer.requestKeyFrame();
              console.log(`[SimulcastManager] Key frame requested successfully for consumer ${consumer.id}`);
            } catch (pliError) {
              console.warn(`[SimulcastManager] Failed to request key frame:`, pliError);
            }
          }
        }
        
        this.emit('preferredLayerSet', {
          consumerId: consumer.id,
          layer,
          previousLayer,
          requestedKeyFrame: isLayerChange && previousLayer !== null,
        });
      } catch (error) {
        console.error(`[SimulcastManager] Failed to set preferred layers:`, error);
        throw error;
      }
    }
  }

  async setStrategy(
    consumer: Consumer,
    strategy: LayerSelectionStrategy
  ): Promise<void> {
    const previousStrategy = this.config.strategy;
    this.config.strategy = strategy;

    console.log(`[SimulcastManager] Strategy changed from ${previousStrategy} to ${strategy}`);

    // Immediately apply the new strategy
    const info = this.consumerLayers.get(consumer.id);
    if (info && this.userBandwidthEstimates.has(info.userId)) {
      const estimate = this.userBandwidthEstimates.get(info.userId)!;
      await this.applyAdaptiveStrategy(consumer, estimate);
    }

    this.emit('strategyChanged', strategy);
  }

  updateBandwidthEstimate(estimate: BandwidthEstimate): void {
    this.userBandwidthEstimates.set(estimate.userId, estimate);
    console.log(`[SimulcastManager] Updated bandwidth estimate for user ${estimate.userId}: ` +
      `downlink=${estimate.downlinkBitrate}bps, uplink=${estimate.uplinkBitrate}bps`);

    this.emit('bandwidthEstimateUpdated', estimate);
  }

  async applyAdaptiveStrategy(consumer: Consumer, estimate: BandwidthEstimate): Promise<void> {
    const info = this.consumerLayers.get(consumer.id);
    if (!info) {
      return;
    }

    const producerInfo = this.producerInfo.get(info.producerId);
    if (!producerInfo) {
      return;
    }

    let targetLayer: SimulcastLayer;
    const availableBitrate = estimate.availableBitrate || estimate.downlinkBitrate;

    // Determine spatial layer based on bitrate
    if (availableBitrate <= 0) {
      targetLayer = { spatialLayer: 0, temporalLayer: 0 };
    } else if (availableBitrate < this.config.bitrateThresholds.low) {
      targetLayer = { spatialLayer: 0, temporalLayer: this.config.enableTemporalLayerSwitching ? 1 : 0 };
    } else if (availableBitrate < this.config.bitrateThresholds.medium) {
      targetLayer = { spatialLayer: 1, temporalLayer: this.config.enableTemporalLayerSwitching ? 2 : 0 };
    } else {
      targetLayer = { spatialLayer: 2, temporalLayer: this.config.enableTemporalLayerSwitching ? 2 : 0 };
    }

    // Validate and clamp the layer
    if (!this.config.enableSpatialLayerSwitching && info.currentLayer) {
      targetLayer.spatialLayer = info.currentLayer.spatialLayer;
    }

    if (!this.config.enableTemporalLayerSwitching && info.currentLayer) {
      targetLayer.temporalLayer = info.currentLayer.temporalLayer;
    }

    targetLayer = this.clampLayer(targetLayer, producerInfo);

    // Only change if different from current layer
    if (!this.areLayersEqual(info.currentLayer, targetLayer)) {
      console.log(`[SimulcastManager] Adaptive strategy changing layer from ` +
        `${JSON.stringify(info.currentLayer)} to ${JSON.stringify(targetLayer)} ` +
        `based on bitrate ${availableBitrate}bps`);

      await this.setPreferredLayer(consumer, targetLayer);
    }
  }

  async forceLowestQuality(consumer: Consumer): Promise<void> {
    const info = this.consumerLayers.get(consumer.id);
    if (!info) {
      return;
    }

    const producerInfo = this.producerInfo.get(info.producerId);
    if (!producerInfo) {
      return;
    }

    const lowestLayer: SimulcastLayer = { spatialLayer: 0, temporalLayer: 0 };
    await this.setPreferredLayer(consumer, lowestLayer);
  }

  async forceHighestQuality(consumer: Consumer): Promise<void> {
    const info = this.consumerLayers.get(consumer.id);
    if (!info) {
      return;
    }

    const producerInfo = this.producerInfo.get(info.producerId);
    if (!producerInfo) {
      return;
    }

    const highestLayer: SimulcastLayer = {
      spatialLayer: producerInfo.spatialLayers - 1,
      temporalLayer: producerInfo.temporalLayers - 1,
    };
    await this.setPreferredLayer(consumer, highestLayer);
  }

  getConsumerLayerInfo(consumerId: string): ConsumerLayerInfo | undefined {
    return this.consumerLayers.get(consumerId);
  }

  getProducerInfo(producerId: string): ProducerSimulcastInfo | undefined {
    return this.producerInfo.get(producerId);
  }

  getConsumerLayersForProducer(producerId: string): ConsumerLayerInfo[] {
    const layers: ConsumerLayerInfo[] = [];
    for (const info of this.consumerLayers.values()) {
      if (info.producerId === producerId) {
        layers.push({ ...info });
      }
    }
    return layers;
  }

  getBandwidthEstimate(userId: string): BandwidthEstimate | undefined {
    return this.userBandwidthEstimates.get(userId);
  }

  private generateAllLayers(spatialLayers: number, temporalLayers: number): SimulcastLayer[] {
    const layers: SimulcastLayer[] = [];
    for (let s = 0; s < spatialLayers; s++) {
      for (let t = 0; t < temporalLayers; t++) {
        layers.push({ spatialLayer: s, temporalLayer: t });
      }
    }
    return layers;
  }

  private isLayerAvailable(layer: SimulcastLayer, info: ProducerSimulcastInfo): boolean {
    return (
      layer.spatialLayer >= 0 &&
      layer.spatialLayer < info.spatialLayers &&
      layer.temporalLayer >= 0 &&
      layer.temporalLayer < info.temporalLayers
    );
  }

  private getClosestAvailableLayer(layer: SimulcastLayer, info: ProducerSimulcastInfo): SimulcastLayer {
    return {
      spatialLayer: Math.max(0, Math.min(layer.spatialLayer, info.spatialLayers - 1)),
      temporalLayer: Math.max(0, Math.min(layer.temporalLayer, info.temporalLayers - 1)),
    };
  }

  private clampLayer(layer: SimulcastLayer, info: ProducerSimulcastInfo): SimulcastLayer {
    return {
      spatialLayer: Math.max(0, Math.min(layer.spatialLayer, info.spatialLayers - 1)),
      temporalLayer: Math.max(0, Math.min(layer.temporalLayer, info.temporalLayers - 1)),
    };
  }

  private areLayersEqual(a: SimulcastLayer | null, b: SimulcastLayer | null): boolean {
    if (a === null && b === null) return true;
    if (a === null || b === null) return false;
    return a.spatialLayer === b.spatialLayer && a.temporalLayer === b.temporalLayer;
  }
}

export { SimulcastManager, LayerSelectionStrategy, DEFAULT_CONFIG };
export type { SimulcastConfig, ConsumerLayerInfo, ProducerSimulcastInfo };
