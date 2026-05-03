import dotenv from 'dotenv';
import { RoomConfig } from '../types';

dotenv.config();

interface ServerConfig {
  wsPort: number;
  httpPort: number;
}

interface MediasoupConfig {
  listenIp: string;
  announcedIp: string;
  minPort: number;
  maxPort: number;
}

interface RecordingConfig {
  outputDir: string;
}

class Config {
  private static instance: Config;
  
  public readonly server: ServerConfig;
  public readonly mediasoup: MediasoupConfig;
  public readonly recording: RecordingConfig;
  public readonly defaultRoomConfig: RoomConfig;

  private constructor() {
    this.server = {
      wsPort: parseInt(process.env.WS_PORT || '8080', 10),
      httpPort: parseInt(process.env.HTTP_PORT || '3000', 10),
    };

    this.mediasoup = {
      listenIp: process.env.WEBRTC_LISTEN_IP || '127.0.0.1',
      announcedIp: process.env.WEBRTC_ANNOUNCED_IP || '127.0.0.1',
      minPort: parseInt(process.env.WEBRTC_MIN_PORT || '10000', 10),
      maxPort: parseInt(process.env.WEBRTC_MAX_PORT || '10100', 10),
    };

    this.recording = {
      outputDir: process.env.RECORDINGS_DIR || './recordings',
    };

    this.defaultRoomConfig = {
      maxParticipants: 100,
      simulcast: {
        enabled: true,
        layers: 3,
      },
      nack: {
        enabled: true,
        maxNacks: 5,
        nackInterval: 100,
        reorderingWindow: 128,
      },
      congestionControl: {
        enabled: true,
        initialBitrate: 1000000,
        minBitrate: 100000,
        maxBitrate: 5000000,
        maxPaddingBitrate: 2500000,
        useNack: true,
        usePli: true,
        useFir: true,
      },
      recording: {
        outputDir: this.recording.outputDir,
        format: 'webm',
        includeAudio: true,
        includeVideo: true,
        videoCodec: 'vp8',
        audioCodec: 'opus',
      },
    };
  }

  public static getInstance(): Config {
    if (!Config.instance) {
      Config.instance = new Config();
    }
    return Config.instance;
  }
}

export const config = Config.getInstance();
