import { EventEmitter } from 'events';
import {
  Transport,
  Producer,
  Consumer,
  RtpCapabilities,
  DtlsParameters,
  RtpParameters,
} from 'mediasoup/lib/types';
import { MediaServer } from './MediaServer';
import { Room } from '../room';

interface ParticipantTransports {
  sendTransport: Transport | null;
  recvTransport: Transport | null;
}

interface ParticipantMedias {
  producers: Map<string, Producer>;
  consumers: Map<string, Consumer>;
}

class ConnectionManager extends EventEmitter {
  private mediaServer: MediaServer;
  private roomToRouterId: Map<string, string> = new Map();
  private participantTransports: Map<string, Map<string, ParticipantTransports>> = new Map();
  private participantMedias: Map<string, Map<string, ParticipantMedias>> = new Map();
  
  private cleaningParticipants: Set<string> = new Set();

  private getParticipantKey(roomId: string, userId: string): string {
    return `${roomId}:${userId}`;
  }

  constructor(mediaServer: MediaServer) {
    super();
    this.mediaServer = mediaServer;
  }

  async initializeRoom(roomId: string): Promise<void> {
    if (this.roomToRouterId.has(roomId)) {
      return;
    }

    const router = await this.mediaServer.getOrCreateRouter(roomId);
    this.roomToRouterId.set(roomId, router.id);

    this.participantTransports.set(roomId, new Map());
    this.participantMedias.set(roomId, new Map());

    console.log(`Room ${roomId} initialized with router ${router.id}`);
  }

  getRouterRtpCapabilities(roomId: string): RtpCapabilities | undefined {
    const routerId = this.roomToRouterId.get(roomId);
    if (!routerId) {
      return undefined;
    }
    return this.mediaServer.getRouterRtpCapabilities(routerId);
  }

  async createSendTransport(roomId: string, userId: string): Promise<Transport> {
    const routerId = this.roomToRouterId.get(roomId);
    if (!routerId) {
      throw new Error(`Room ${roomId} not initialized`);
    }

    const transports = this.getOrCreateParticipantTransports(roomId, userId);

    if (transports.sendTransport) {
      transports.sendTransport.close();
    }

    const transport = await this.mediaServer.createWebRtcTransport(routerId, {
      enableSctp: true,
    });

    transport.on('dtlsstatechange', (dtlsState) => {
      if (dtlsState === 'closed') {
        console.log(`Send transport DTLS closed for user ${userId} in room ${roomId}`);
        transport.close();
      }
    });

    transport.on('close', () => {
      console.log(`Send transport closed for user ${userId} in room ${roomId}`);
      this.emit('sendTransportClosed', { roomId, userId, transportId: transport.id });
    });

    transport.on('iceselectedtuplechange', (tuple) => {
      console.log(`Send transport ICE selected tuple: ${tuple.localIp}:${tuple.localPort} <-> ${tuple.remoteIp}:${tuple.remotePort}`);
    });

    transports.sendTransport = transport;

    return transport;
  }

  async createRecvTransport(roomId: string, userId: string): Promise<Transport> {
    const routerId = this.roomToRouterId.get(roomId);
    if (!routerId) {
      throw new Error(`Room ${roomId} not initialized`);
    }

    const transports = this.getOrCreateParticipantTransports(roomId, userId);

    if (transports.recvTransport) {
      transports.recvTransport.close();
    }

    const transport = await this.mediaServer.createWebRtcTransport(routerId, {
      enableSctp: true,
    });

    transport.on('dtlsstatechange', (dtlsState) => {
      if (dtlsState === 'closed') {
        console.log(`Recv transport DTLS closed for user ${userId} in room ${roomId}`);
        transport.close();
      }
    });

    transport.on('close', () => {
      console.log(`Recv transport closed for user ${userId} in room ${roomId}`);
      this.emit('recvTransportClosed', { roomId, userId, transportId: transport.id });
    });

    transport.on('iceselectedtuplechange', (tuple) => {
      console.log(`Recv transport ICE selected tuple: ${tuple.localIp}:${tuple.localPort} <-> ${tuple.remoteIp}:${tuple.remotePort}`);
    });

    transports.recvTransport = transport;

    return transport;
  }

  async connectTransport(
    roomId: string,
    userId: string,
    transportId: string,
    dtlsParameters: DtlsParameters
  ): Promise<void> {
    const transports = this.participantTransports.get(roomId);
    if (!transports) {
      throw new Error(`Room ${roomId} not found`);
    }

    const participantTransports = transports.get(userId);
    if (!participantTransports) {
      throw new Error(`Participant ${userId} not found in room ${roomId}`);
    }

    let transport: Transport | null = null;

    if (participantTransports.sendTransport?.id === transportId) {
      transport = participantTransports.sendTransport;
    } else if (participantTransports.recvTransport?.id === transportId) {
      transport = participantTransports.recvTransport;
    }

    if (!transport) {
      throw new Error(`Transport ${transportId} not found for user ${userId}`);
    }

    await transport.connect({ dtlsParameters });
    console.log(`Transport ${transportId} connected for user ${userId} in room ${roomId}`);
  }

  async produce(
    roomId: string,
    userId: string,
    transportId: string,
    kind: 'audio' | 'video',
    rtpParameters: RtpParameters,
    appData?: Record<string, unknown>
  ): Promise<Producer> {
    const transports = this.participantTransports.get(roomId);
    if (!transports) {
      throw new Error(`Room ${roomId} not found`);
    }

    const participantTransports = transports.get(userId);
    if (!participantTransports) {
      throw new Error(`Participant ${userId} not found in room ${roomId}`);
    }

    if (participantTransports.sendTransport?.id !== transportId) {
      throw new Error(`Invalid send transport ID: ${transportId}`);
    }

    const medias = this.getOrCreateParticipantMedias(roomId, userId);

    const producer = await participantTransports.sendTransport.produce({
      kind,
      rtpParameters,
      appData: {
        ...appData,
        userId,
        roomId,
      },
    });

    medias.producers.set(producer.id, producer);

    console.log(`Producer created: ${producer.id} (kind: ${kind}, user: ${userId}, room: ${roomId})`);

    producer.on('score', (score) => {
      this.emit('producerScore', {
        roomId,
        userId,
        producerId: producer.id,
        score,
      });
    });

    producer.on('videoorientationchange', (videoOrientation) => {
      console.log(`Producer ${producer.id} video orientation changed:`, videoOrientation);
    });

    this.emit('newProducer', {
      roomId,
      userId,
      producerId: producer.id,
      kind,
    });

    return producer;
  }

  async consume(
    roomId: string,
    userId: string,
    transportId: string,
    producerId: string,
    rtpCapabilities: RtpCapabilities,
    paused?: boolean,
    preferredLayers?: { spatialLayer: number; temporalLayer: number }
  ): Promise<Consumer> {
    const routerId = this.roomToRouterId.get(roomId);
    if (!routerId) {
      throw new Error(`Room ${roomId} not initialized`);
    }

    const transports = this.participantTransports.get(roomId);
    if (!transports) {
      throw new Error(`Room ${roomId} not found`);
    }

    const participantTransports = transports.get(userId);
    if (!participantTransports) {
      throw new Error(`Participant ${userId} not found in room ${roomId}`);
    }

    if (participantTransports.recvTransport?.id !== transportId) {
      throw new Error(`Invalid recv transport ID: ${transportId}`);
    }

    const router = this.mediaServer.getRouter(routerId);
    if (!router) {
      throw new Error(`Router ${routerId} not found`);
    }

    if (!router.canConsume({ producerId, rtpCapabilities })) {
      throw new Error(`Cannot consume producer ${producerId} with given RTP capabilities`);
    }

    const medias = this.getOrCreateParticipantMedias(roomId, userId);

    const consumer = await participantTransports.recvTransport.consume({
      producerId,
      rtpCapabilities,
      paused: paused || false,
      preferredLayers,
    });

    medias.consumers.set(consumer.id, consumer);

    console.log(`Consumer created: ${consumer.id} (producer: ${producerId}, user: ${userId}, room: ${roomId})`);

    consumer.on('score', (score) => {
      this.emit('consumerScore', {
        roomId,
        userId,
        consumerId: consumer.id,
        producerId,
        score,
      });
    });

    consumer.on('layerschange', (layers) => {
      this.emit('consumerLayersChange', {
        roomId,
        userId,
        consumerId: consumer.id,
        producerId,
        layers,
      });
    });

    this.emit('newConsumer', {
      roomId,
      userId,
      consumerId: consumer.id,
      producerId,
      kind: consumer.kind,
    });

    return consumer;
  }

  async closeProducer(roomId: string, userId: string, producerId: string): Promise<void> {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return;
    }

    const participantMedias = medias.get(userId);
    if (!participantMedias) {
      return;
    }

    const producer = participantMedias.producers.get(producerId);
    if (producer) {
      producer.close();
      participantMedias.producers.delete(producerId);
      console.log(`Producer ${producerId} closed for user ${userId} in room ${roomId}`);
      this.emit('producerClosed', { roomId, userId, producerId });
    }
  }

  async closeConsumer(roomId: string, userId: string, consumerId: string): Promise<void> {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return;
    }

    const participantMedias = medias.get(userId);
    if (!participantMedias) {
      return;
    }

    const consumer = participantMedias.consumers.get(consumerId);
    if (consumer) {
      consumer.close();
      participantMedias.consumers.delete(consumerId);
      console.log(`Consumer ${consumerId} closed for user ${userId} in room ${roomId}`);
      this.emit('consumerClosed', { roomId, userId, consumerId });
    }
  }

  getProducer(roomId: string, userId: string, producerId: string): Producer | undefined {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return undefined;
    }

    const participantMedias = medias.get(userId);
    if (!participantMedias) {
      return undefined;
    }

    return participantMedias.producers.get(producerId);
  }

  getConsumer(roomId: string, userId: string, consumerId: string): Consumer | undefined {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return undefined;
    }

    const participantMedias = medias.get(userId);
    if (!participantMedias) {
      return undefined;
    }

    return participantMedias.consumers.get(consumerId);
  }

  getProducers(roomId: string, userId: string): Producer[] {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return [];
    }

    const participantMedias = medias.get(userId);
    if (!participantMedias) {
      return [];
    }

    return Array.from(participantMedias.producers.values());
  }

  getAllProducersInRoom(roomId: string): { userId: string; producer: Producer }[] {
    const medias = this.participantMedias.get(roomId);
    if (!medias) {
      return [];
    }

    const result: { userId: string; producer: Producer }[] = [];

    medias.forEach((participantMedias, userId) => {
      participantMedias.producers.forEach((producer) => {
        result.push({ userId, producer });
      });
    });

    return result;
  }

  async cleanupParticipant(roomId: string, userId: string): Promise<void> {
    const participantKey = this.getParticipantKey(roomId, userId);
    
    if (this.cleaningParticipants.has(participantKey)) {
      console.log(`[ConnectionManager] Participant ${userId} in room ${roomId} is already being cleaned up, skipping`);
      return;
    }
    
    this.cleaningParticipants.add(participantKey);
    console.log(`[ConnectionManager] Starting cleanup for participant ${userId} in room ${roomId}`);
    
    try {
      const medias = this.participantMedias.get(roomId);
      if (medias) {
        const participantMedias = medias.get(userId);
        if (participantMedias) {
          const consumerIds = Array.from(participantMedias.consumers.keys());
          for (const consumerId of consumerIds) {
            if (this.cleaningParticipants.has(participantKey)) {
              await this.closeConsumer(roomId, userId, consumerId);
            }
          }

          const producerIds = Array.from(participantMedias.producers.keys());
          for (const producerId of producerIds) {
            if (this.cleaningParticipants.has(participantKey)) {
              await this.closeProducer(roomId, userId, producerId);
            }
          }

          medias.delete(userId);
        }
      }

      const transports = this.participantTransports.get(roomId);
      if (transports) {
        const participantTransports = transports.get(userId);
        if (participantTransports) {
          if (participantTransports.sendTransport) {
            try {
              participantTransports.sendTransport.close();
            } catch (e) {
              console.warn(`[ConnectionManager] Error closing send transport:`, e);
            }
          }
          if (participantTransports.recvTransport) {
            try {
              participantTransports.recvTransport.close();
            } catch (e) {
              console.warn(`[ConnectionManager] Error closing recv transport:`, e);
            }
          }
          transports.delete(userId);
        }
      }
    } finally {
      this.cleaningParticipants.delete(participantKey);
      console.log(`[ConnectionManager] Finished cleanup for participant ${userId} in room ${roomId}`);
    }
  }

  async cleanupRoom(roomId: string): Promise<void> {
    const medias = this.participantMedias.get(roomId);
    if (medias) {
      const userIds = Array.from(medias.keys());
      for (const userId of userIds) {
        await this.cleanupParticipant(roomId, userId);
      }
      this.participantMedias.delete(roomId);
    }

    this.participantTransports.delete(roomId);
    this.roomToRouterId.delete(roomId);

    this.mediaServer.closeRouter(roomId);

    console.log(`Room ${roomId} cleaned up`);
  }

  private getOrCreateParticipantTransports(roomId: string, userId: string): ParticipantTransports {
    let transports = this.participantTransports.get(roomId);
    if (!transports) {
      transports = new Map();
      this.participantTransports.set(roomId, transports);
    }

    let participantTransports = transports.get(userId);
    if (!participantTransports) {
      participantTransports = {
        sendTransport: null,
        recvTransport: null,
      };
      transports.set(userId, participantTransports);
    }

    return participantTransports;
  }

  private getOrCreateParticipantMedias(roomId: string, userId: string): ParticipantMedias {
    let medias = this.participantMedias.get(roomId);
    if (!medias) {
      medias = new Map();
      this.participantMedias.set(roomId, medias);
    }

    let participantMedias = medias.get(userId);
    if (!participantMedias) {
      participantMedias = {
        producers: new Map(),
        consumers: new Map(),
      };
      medias.set(userId, participantMedias);
    }

    return participantMedias;
  }
}

export { ConnectionManager };
