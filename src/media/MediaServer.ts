import { EventEmitter } from 'events';
import * as mediasoup from 'mediasoup';
import { Worker, Router, RtpCapabilities } from 'mediasoup/lib/types';
import { config } from '../config';

interface MediaCodec {
  kind: 'audio' | 'video';
  mimeType: string;
  clockRate: number;
  channels?: number;
  preferredPayloadType?: number;
  parameters?: Record<string, unknown>;
  rtcpFeedback?: mediasoup.types.RtcpFeedback[];
}

interface RouterConfig {
  mediaCodecs: MediaCodec[];
}

class MediaServer extends EventEmitter {
  private worker: Worker | null = null;
  private routers: Map<string, Router> = new Map();

  constructor() {
    super();
  }

  async initialize(): Promise<void> {
    if (this.worker) {
      console.warn('MediaServer is already initialized');
      return;
    }

    console.log('Initializing MediaServer...');

    this.worker = await mediasoup.createWorker({
      logLevel: 'warn',
      logTags: ['info', 'ice', 'dtls', 'rtp', 'srtp', 'rtcp'],
      rtcMinPort: config.mediasoup.minPort,
      rtcMaxPort: config.mediasoup.maxPort,
    });

    this.worker.on('died', (error) => {
      console.error('Mediasoup worker died:', error);
      this.emit('workerDied', error);
      this.worker = null;
    });

    console.log('MediaServer initialized successfully');
    this.emit('ready');
  }

  async createRouter(routerId: string): Promise<Router> {
    if (!this.worker) {
      throw new Error('MediaServer not initialized');
    }

    if (this.routers.has(routerId)) {
      throw new Error(`Router with ID ${routerId} already exists`);
    }

    const mediaCodecs: mediasoup.types.RtpCodecCapability[] = [
      {
        kind: 'audio',
        mimeType: 'audio/opus',
        clockRate: 48000,
        channels: 2,
        preferredPayloadType: 111,
        parameters: {
          'maxplaybackrate': 48000,
          'minptime': 10,
          'ptime': 20,
          'useinbandfec': 1,
          'usedtx': 0,
        },
        rtcpFeedback: [
          { type: 'transport-cc' },
          { type: 'nack' },
        ],
      },
      {
        kind: 'video',
        mimeType: 'video/VP8',
        clockRate: 90000,
        preferredPayloadType: 96,
        parameters: {
          'x-google-start-bitrate': 1000,
        },
        rtcpFeedback: [
          { type: 'nack' },
          { type: 'nack', parameter: 'pli' },
          { type: 'ccm', parameter: 'fir' },
          { type: 'transport-cc' },
          { type: 'goog-remb' },
        ],
      },
      {
        kind: 'video',
        mimeType: 'video/VP9',
        clockRate: 90000,
        preferredPayloadType: 98,
        parameters: {
          'profile-id': 2,
          'x-google-start-bitrate': 1000,
        },
        rtcpFeedback: [
          { type: 'nack' },
          { type: 'nack', parameter: 'pli' },
          { type: 'ccm', parameter: 'fir' },
          { type: 'transport-cc' },
          { type: 'goog-remb' },
        ],
      },
      {
        kind: 'video',
        mimeType: 'video/h264',
        clockRate: 90000,
        preferredPayloadType: 100,
        parameters: {
          'packetization-mode': 1,
          'profile-level-id': '4d0032',
          'level-asymmetry-allowed': 1,
          'x-google-start-bitrate': 1000,
        },
        rtcpFeedback: [
          { type: 'nack' },
          { type: 'nack', parameter: 'pli' },
          { type: 'ccm', parameter: 'fir' },
          { type: 'transport-cc' },
          { type: 'goog-remb' },
        ],
      },
    ];

    const routerOptions: mediasoup.types.RouterOptions = {
      mediaCodecs,
    };

    const router = await this.worker.createRouter(routerOptions);

    router.on('workerclose', () => {
      console.log(`Router ${routerId} closed due to worker close`);
      this.routers.delete(routerId);
      this.emit('routerClosed', routerId);
    });

    this.routers.set(routerId, router);
    console.log(`Router created: ${routerId}`);
    this.emit('routerCreated', routerId, router);

    return router;
  }

  getRouter(routerId: string): Router | undefined {
    return this.routers.get(routerId);
  }

  getOrCreateRouter(routerId: string): Promise<Router> {
    const existingRouter = this.routers.get(routerId);
    if (existingRouter) {
      return Promise.resolve(existingRouter);
    }
    return this.createRouter(routerId);
  }

  closeRouter(routerId: string): boolean {
    const router = this.routers.get(routerId);
    if (router) {
      router.close();
      this.routers.delete(routerId);
      console.log(`Router closed: ${routerId}`);
      this.emit('routerClosed', routerId);
      return true;
    }
    return false;
  }

  getRouterRtpCapabilities(routerId: string): RtpCapabilities | undefined {
    const router = this.routers.get(routerId);
    if (router) {
      return router.rtpCapabilities;
    }
    return undefined;
  }

  async createWebRtcTransport(
    routerId: string,
    options?: Partial<mediasoup.types.WebRtcTransportOptions>
  ): Promise<mediasoup.types.WebRtcTransport> {
    const router = this.routers.get(routerId);
    if (!router) {
      throw new Error(`Router ${routerId} not found`);
    }

    const transportOptions: mediasoup.types.WebRtcTransportOptions = {
      listenIps: [
        {
          ip: config.mediasoup.listenIp,
          announcedIp: config.mediasoup.announcedIp,
        },
      ],
      enableUdp: true,
      enableTcp: true,
      preferUdp: true,
      initialAvailableOutgoingBitrate: 1000000,
      minimumAvailableOutgoingBitrate: 600000,
      maxSctpMessageSize: 262144,
      ...options,
    };

    const transport = await router.createWebRtcTransport(transportOptions);

    console.log(`WebRtcTransport created: ${transport.id} (router: ${routerId})`);

    return transport;
  }

  async createPlainTransport(
    routerId: string,
    options?: Partial<mediasoup.types.PlainTransportOptions>
  ): Promise<mediasoup.types.PlainTransport> {
    const router = this.routers.get(routerId);
    if (!router) {
      throw new Error(`Router ${routerId} not found`);
    }

    const transportOptions: mediasoup.types.PlainTransportOptions = {
      listenIp: {
        ip: config.mediasoup.listenIp,
        announcedIp: config.mediasoup.announcedIp,
      },
      rtcpMux: true,
      comedia: false,
      enableSrtp: true,
      srtpCryptoSuite: 'AES_CM_128_HMAC_SHA1_80',
      ...options,
    };

    const transport = await router.createPlainTransport(transportOptions);

    console.log(`PlainTransport created: ${transport.id} (router: ${routerId})`);

    return transport;
  }

  async close(): Promise<void> {
    console.log('Closing MediaServer...');

    // Close all routers
    for (const [routerId, router] of this.routers) {
      router.close();
      this.emit('routerClosed', routerId);
    }
    this.routers.clear();

    // Close worker
    if (this.worker) {
      this.worker.close();
      this.worker = null;
    }

    console.log('MediaServer closed');
    this.emit('closed');
  }

  isInitialized(): boolean {
    return this.worker !== null;
  }

  getWorker(): Worker | null {
    return this.worker;
  }

  getRouterCount(): number {
    return this.routers.size;
  }
}

export { MediaServer };
