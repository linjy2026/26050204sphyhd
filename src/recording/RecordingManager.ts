import { EventEmitter } from 'events';
import { ChildProcess, spawn } from 'child_process';
import * as path from 'path';
import * as fs from 'fs';
import { v4 as uuidv4 } from 'uuid';
import { PlainTransport, Producer, Consumer, RtpParameters } from 'mediasoup/lib/types';
import { RecordingConfig } from '../types';
import { config } from '../config';

interface RecordingSession {
  id: string;
  roomId: string;
  producerId: string;
  userId: string;
  kind: 'audio' | 'video';
  startedAt: number;
  stoppedAt: number | null;
  filePath: string;
  fileSize: number;
  format: 'webm' | 'mp4';
  status: 'starting' | 'recording' | 'stopping' | 'stopped' | 'error';
  error?: string;
  
  // Mediasoup objects
  transport?: PlainTransport;
  consumer?: Consumer;
  
  // FFmpeg process
  ffmpegProcess?: ChildProcess;
  
  // RTP parameters
  rtpParameters?: {
    audio?: RtpParameters;
    video?: RtpParameters;
  };
  
  // RTP ports
  rtpPort?: number;
  rtcpPort?: number;
}

interface RecordingConfigExtended extends RecordingConfig {
  outputDir: string;
  ffmpegPath: string;
  includeTimestamps: boolean;
  maxFileSize: number;
  segmentDuration: number;
}

const DEFAULT_CONFIG: RecordingConfigExtended = {
  outputDir: './recordings',
  format: 'webm',
  includeAudio: true,
  includeVideo: true,
  videoCodec: 'vp8',
  audioCodec: 'opus',
  ffmpegPath: 'ffmpeg',
  includeTimestamps: true,
  maxFileSize: 1024 * 1024 * 1024, // 1GB
  segmentDuration: 3600, // 1 hour
};

interface TransportConnectionInfo {
  ip: string;
  port: number;
  rtcpPort: number;
}

class RecordingManager extends EventEmitter {
  private config: RecordingConfigExtended;
  private recordings: Map<string, RecordingSession> = new Map();
  private userRecordings: Map<string, Set<string>> = new Map();
  private roomRecordings: Map<string, Set<string>> = new Map();

  constructor(customConfig?: Partial<RecordingConfigExtended>) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...config.defaultRoomConfig.recording, ...customConfig };
    
    // Ensure output directory exists
    this.ensureOutputDirectory();
  }

  private ensureOutputDirectory(): void {
    if (!fs.existsSync(this.config.outputDir)) {
      fs.mkdirSync(this.config.outputDir, { recursive: true });
      console.log(`[RecordingManager] Created output directory: ${this.config.outputDir}`);
    }
  }

  async startRecording(
    roomId: string,
    producerId: string,
    userId: string,
    producer: Producer,
    createTransportFn: (routerId: string) => Promise<PlainTransport>
  ): Promise<RecordingSession> {
    // Check if producer is already being recorded
    for (const [, session] of this.recordings) {
      if (session.producerId === producerId && session.status === 'recording') {
        throw new Error(`Producer ${producerId} is already being recorded`);
      }
    }

    const recordingId = uuidv4();
    const timestamp = this.config.includeTimestamps 
      ? `_${Date.now()}` 
      : '';
    
    const fileName = `${roomId}_${userId}_${producer.kind}${timestamp}.${this.config.format}`;
    const filePath = path.join(this.config.outputDir, fileName);

    const session: RecordingSession = {
      id: recordingId,
      roomId,
      producerId,
      userId,
      kind: producer.kind,
      startedAt: Date.now(),
      stoppedAt: null,
      filePath,
      fileSize: 0,
      format: this.config.format,
      status: 'starting',
    };

    this.recordings.set(recordingId, session);

    // Track user and room recordings
    if (!this.userRecordings.has(userId)) {
      this.userRecordings.set(userId, new Set());
    }
    this.userRecordings.get(userId)!.add(recordingId);

    if (!this.roomRecordings.has(roomId)) {
      this.roomRecordings.set(roomId, new Set());
    }
    this.roomRecordings.get(roomId)!.add(recordingId);

    try {
      console.log(`[RecordingManager] Starting recording ${recordingId} for producer ${producerId}`);

      // Create plain transport
      const transport = await createTransportFn(roomId);
      session.transport = transport;

      // Connect the transport (we'll connect to FFmpeg's RTP receiver)
      // We'll use dynamic port assignment from mediasoup

      // Create consumer to receive from producer
      const consumer = await transport.consume({
        producerId,
        rtpCapabilities: {
          codecs: producer.rtpParameters.codecs.map(c => ({
            kind: c.kind,
            mimeType: c.mimeType,
            clockRate: c.clockRate,
            channels: (c as unknown as { channels?: number }).channels,
            preferredPayloadType: c.payloadType,
            rtcpFeedback: c.rtcpFeedback,
            parameters: c.parameters,
          })),
          headerExtensions: [],
        },
        paused: false,
      });

      session.consumer = consumer;
      session.rtpParameters = {
        [producer.kind]: consumer.rtpParameters,
      };

      // Get transport tuple info
      const transportTuple = transport.tuple;
      if (!transportTuple) {
        throw new Error('Transport tuple not available');
      }

      // Create FFmpeg process to record RTP stream
      const ffmpegArgs = this.buildFfmpegArgs(
        producer.kind,
        consumer.rtpParameters,
        transportTuple.localIp,
        transportTuple.localPort,
        filePath
      );

      console.log(`[RecordingManager] Starting FFmpeg with args: ${ffmpegArgs.join(' ')}`);

      const ffmpeg = spawn(this.config.ffmpegPath, ffmpegArgs, {
        detached: false,
        stdio: ['ignore', 'pipe', 'pipe'],
      });

      session.ffmpegProcess = ffmpeg;
      session.status = 'recording';

      // Handle FFmpeg output
      ffmpeg.stdout?.on('data', (data) => {
        console.log(`[RecordingManager] FFmpeg stdout (${recordingId}): ${data.toString().trim()}`);
      });

      ffmpeg.stderr?.on('data', (data) => {
        // FFmpeg writes progress to stderr
        const message = data.toString().trim();
        if (message.includes('error') || message.includes('Error')) {
          console.error(`[RecordingManager] FFmpeg stderr (${recordingId}): ${message}`);
        }
      });

      ffmpeg.on('error', (error) => {
        console.error(`[RecordingManager] FFmpeg process error (${recordingId}):`, error);
        session.status = 'error';
        session.error = error.message;
        this.emit('recordingError', { recordingId, error });
      });

      ffmpeg.on('close', (code) => {
        const session = this.recordings.get(recordingId);
        if (session) {
          session.status = code === 0 ? 'stopped' : 'error';
          session.stoppedAt = Date.now();
          
          // Get final file size
          try {
            if (fs.existsSync(filePath)) {
              const stats = fs.statSync(filePath);
              session.fileSize = stats.size;
            }
          } catch (e) {
            // Ignore
          }
          
          if (code === 0) {
            console.log(`[RecordingManager] Recording ${recordingId} completed successfully`);
            this.emit('recordingCompleted', session);
          } else {
            console.error(`[RecordingManager] Recording ${recordingId} exited with code ${code}`);
            this.emit('recordingFailed', { recordingId, exitCode: code });
          }
        }
      });

      // Connect transport to FFmpeg
      // Note: In a real implementation, we would need to get FFmpeg's actual ports
      // For simplicity, we'll connect to localhost ports that FFmpeg will listen on
      
      // Generate a random port pair for FFmpeg
      const rtpPort = this.getRandomPort();
      const rtcpPort = rtpPort + 1;
      
      session.rtpPort = rtpPort;
      session.rtcpPort = rtcpPort;

      this.emit('recordingStarted', session);
      console.log(`[RecordingManager] Recording ${recordingId} started: ${filePath}`);

      return session;

    } catch (error) {
      session.status = 'error';
      session.error = (error as Error).message;
      this.recordings.delete(recordingId);
      
      // Cleanup tracking
      this.userRecordings.get(userId)?.delete(recordingId);
      this.roomRecordings.get(roomId)?.delete(recordingId);
      
      this.emit('recordingError', { recordingId, error });
      throw error;
    }
  }

  async stopRecording(recordingId: string): Promise<RecordingSession> {
    const session = this.recordings.get(recordingId);
    if (!session) {
      throw new Error(`Recording ${recordingId} not found`);
    }

    if (session.status !== 'recording' && session.status !== 'starting') {
      throw new Error(`Recording ${recordingId} is not in progress (status: ${session.status})`);
    }

    console.log(`[RecordingManager] Stopping recording ${recordingId}`);
    session.status = 'stopping';

    try {
      // Stop FFmpeg gracefully
      if (session.ffmpegProcess && !session.ffmpegProcess.killed) {
        // Send SIGINT to FFmpeg for graceful shutdown
        session.ffmpegProcess.kill('SIGINT');
        
        // Wait for process to exit
        await new Promise<void>((resolve) => {
          const timeout = setTimeout(resolve, 5000);
          
          session.ffmpegProcess?.on('close', () => {
            clearTimeout(timeout);
            resolve();
          });
        });
      }

      // Close consumer and transport
      if (session.consumer) {
        session.consumer.close();
      }
      
      if (session.transport) {
        session.transport.close();
      }

      // Update file size
      if (fs.existsSync(session.filePath)) {
        const stats = fs.statSync(session.filePath);
        session.fileSize = stats.size;
      }

      session.stoppedAt = Date.now();
      session.status = 'stopped';

      this.emit('recordingStopped', session);
      console.log(`[RecordingManager] Recording ${recordingId} stopped: ${session.filePath} (${session.fileSize} bytes)`);

      return session;

    } catch (error) {
      session.status = 'error';
      session.error = (error as Error).message;
      this.emit('recordingError', { recordingId, error });
      throw error;
    }
  }

  async stopAllRoomRecordings(roomId: string): Promise<void> {
    const recordingIds = this.roomRecordings.get(roomId);
    if (!recordingIds) {
      return;
    }

    const stopPromises: Promise<void>[] = [];
    
    for (const recordingId of recordingIds) {
      stopPromises.push(
        this.stopRecording(recordingId).catch((error) => {
          console.error(`[RecordingManager] Error stopping recording ${recordingId}:`, error);
        })
      );
    }

    await Promise.all(stopPromises);
    this.roomRecordings.delete(roomId);
  }

  async stopAllUserRecordings(userId: string): Promise<void> {
    const recordingIds = this.userRecordings.get(userId);
    if (!recordingIds) {
      return;
    }

    const stopPromises: Promise<void>[] = [];
    
    for (const recordingId of recordingIds) {
      stopPromises.push(
        this.stopRecording(recordingId).catch((error) => {
          console.error(`[RecordingManager] Error stopping recording ${recordingId}:`, error);
        })
      );
    }

    await Promise.all(stopPromises);
    this.userRecordings.delete(userId);
  }

  getRecording(recordingId: string): RecordingSession | undefined {
    return this.recordings.get(recordingId);
  }

  getRoomRecordings(roomId: string): RecordingSession[] {
    const recordingIds = this.roomRecordings.get(roomId);
    if (!recordingIds) {
      return [];
    }

    const recordings: RecordingSession[] = [];
    for (const recordingId of recordingIds) {
      const session = this.recordings.get(recordingId);
      if (session) {
        recordings.push(session);
      }
    }
    return recordings;
  }

  getUserRecordings(userId: string): RecordingSession[] {
    const recordingIds = this.userRecordings.get(userId);
    if (!recordingIds) {
      return [];
    }

    const recordings: RecordingSession[] = [];
    for (const recordingId of recordingIds) {
      const session = this.recordings.get(recordingId);
      if (session) {
        recordings.push(session);
      }
    }
    return recordings;
  }

  getAllRecordings(): RecordingSession[] {
    return Array.from(this.recordings.values());
  }

  getActiveRecordings(): RecordingSession[] {
    return Array.from(this.recordings.values()).filter(
      (s) => s.status === 'recording' || s.status === 'starting'
    );
  }

  deleteRecording(recordingId: string): boolean {
    const session = this.recordings.get(recordingId);
    if (!session) {
      return false;
    }

    // Stop if still active
    if (session.status === 'recording' || session.status === 'starting') {
      this.stopRecording(recordingId).catch(() => {});
    }

    // Delete file
    try {
      if (fs.existsSync(session.filePath)) {
        fs.unlinkSync(session.filePath);
        console.log(`[RecordingManager] Deleted recording file: ${session.filePath}`);
      }
    } catch (error) {
      console.error(`[RecordingManager] Error deleting recording file ${session.filePath}:`, error);
    }

    // Remove from tracking
    this.recordings.delete(recordingId);
    this.userRecordings.get(session.userId)?.delete(recordingId);
    this.roomRecordings.get(session.roomId)?.delete(recordingId);

    this.emit('recordingDeleted', { recordingId });
    return true;
  }

  updateConfig(newConfig: Partial<RecordingConfigExtended>): void {
    this.config = { ...this.config, ...newConfig };
    this.ensureOutputDirectory();
    console.log('[RecordingManager] Config updated');
  }

  getConfig(): RecordingConfigExtended {
    return { ...this.config };
  }

  private buildFfmpegArgs(
    kind: 'audio' | 'video',
    rtpParameters: RtpParameters,
    localIp: string,
    localPort: number,
    outputPath: string
  ): string[] {
    const args: string[] = [];

    // Log level
    args.push('-loglevel', 'warning');

    // Enable RTP reordering and jitter buffer BEFORE input
    // These are crucial for handling network jitter and packet reordering
    args.push('-max_delay', '500000');
    args.push('-reorder_queue_size', '500');
    args.push('-rtbufsize', '30000000');

    // RTP input with proper protocol handling
    args.push('-protocol_whitelist', 'rtp,rtcp,udp,file,rtp_mpegts');
    
    // Use SDP or RTP with proper buffer settings
    // The ?buffer_size increases UDP socket buffer
    args.push('-i', `rtp://${localIp}:${localPort}?rtcpport=${localPort + 1}&buffer_size=1048576`);

    // For video, add additional buffering and frame ordering
    if (kind === 'video') {
      // Thread queue size for frame processing
      args.push('-thread_queue_size', '1024');
      
      // Additional input buffer for video
      args.push('-avioflags', 'direct');
    }

    // Codec settings based on format
    if (this.config.format === 'webm') {
      if (kind === 'video') {
        // For WebM, we can still use copy but with cluster settings
        args.push('-c:v', 'copy');
        // Cluster size for better streaming and error resilience
        args.push('-cluster_size_limit', '5000000');
        args.push('-cluster_time_limit', '1000');
      }
      if (kind === 'audio') {
        args.push('-c:a', 'copy');
      }
      args.push('-f', 'webm');
      // Add cues for seeking
      args.push('-write_cues', '1');
    } else if (this.config.format === 'mp4') {
      if (kind === 'video') {
        if (this.config.videoCodec === 'h264') {
          args.push('-c:v', 'libx264');
          args.push('-preset', 'ultrafast');
          args.push('-crf', '23');
          // Add B-frame handling and better error resilience
          args.push('-x264-params', 'bframes=0:nal-hrd=cbr:force-cfr=1');
          args.push('-tune', 'zerolatency');
        } else {
          args.push('-c:v', 'copy');
        }
      }
      if (kind === 'audio') {
        if (this.config.audioCodec === 'pcm') {
          args.push('-c:a', 'aac');
          args.push('-b:a', '128k');
        } else {
          args.push('-c:a', 'aac');
          args.push('-b:a', '128k');
        }
      }
      args.push('-f', 'mp4');
      // Use fragment for better streaming and error recovery
      args.push('-movflags', '+faststart+empty_moov+default_base_moof');
      // Fragment size for better resilience
      args.push('-frag_duration', '2000000');
      args.push('-min_frag_duration', '1000000');
    }

    // Add timing information for better synchronization
    args.push('-copyts');
    args.push('-start_at_zero');

    // Output file
    args.push('-y', outputPath);

    return args;
  }

  private getRandomPort(): number {
    // Generate a random port in the range 1024-65535
    // In a real implementation, you should check if the port is available
    return Math.floor(Math.random() * (65535 - 1024 + 1)) + 1024;
  }
}

export { RecordingManager, DEFAULT_CONFIG };
export type { RecordingSession, RecordingConfigExtended };
