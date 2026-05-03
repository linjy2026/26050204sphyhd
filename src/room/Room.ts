import { EventEmitter } from 'events';
import { RoomState, UserState, UserRole, RoomConfig } from '../types';
import { config } from '../config';

class Room extends EventEmitter {
  private state: RoomState;
  private config: RoomConfig;
  private users: Map<string, UserState> = new Map();

  constructor(
    public readonly id: string,
    public readonly name: string,
    customConfig?: Partial<RoomConfig>
  ) {
    super();
    this.config = { ...config.defaultRoomConfig, ...customConfig };
    this.state = {
      id,
      name,
      createdAt: Date.now(),
      participants: new Map(),
      recordingId: null,
    };
  }

  getState(): RoomState {
    return this.state;
  }

  getConfig(): RoomConfig {
    return this.config;
  }

  addUser(
    userId: string,
    userName: string,
    role: UserRole = UserRole.PARTICIPANT
  ): UserState {
    if (this.getParticipantCount() >= this.config.maxParticipants) {
      throw new Error('Room is full');
    }

    const userState: UserState = {
      id: userId,
      name: userName,
      role,
      isAudioMuted: false,
      isVideoMuted: false,
      isScreenSharing: false,
      joinTime: Date.now(),
    };

    this.users.set(userId, userState);
    this.emit('userJoined', userId, userState);
    
    return userState;
  }

  removeUser(userId: string): UserState | undefined {
    const userState = this.users.get(userId);
    if (userState) {
      this.users.delete(userId);
      this.emit('userLeft', userId, userState);
      
      if (this.users.size === 0) {
        this.emit('empty');
      }
    }
    return userState;
  }

  getUser(userId: string): UserState | undefined {
    return this.users.get(userId);
  }

  getAllUsers(): Map<string, UserState> {
    return this.users;
  }

  getParticipantCount(): number {
    return this.users.size;
  }

  muteAudio(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && !user.isAudioMuted) {
      user.isAudioMuted = true;
      this.emit('audioMuted', userId);
      return true;
    }
    return false;
  }

  unmuteAudio(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && user.isAudioMuted) {
      user.isAudioMuted = false;
      this.emit('audioUnmuted', userId);
      return true;
    }
    return false;
  }

  muteVideo(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && !user.isVideoMuted) {
      user.isVideoMuted = true;
      this.emit('videoMuted', userId);
      return true;
    }
    return false;
  }

  unmuteVideo(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && user.isVideoMuted) {
      user.isVideoMuted = false;
      this.emit('videoUnmuted', userId);
      return true;
    }
    return false;
  }

  startScreenShare(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && !user.isScreenSharing) {
      user.isScreenSharing = true;
      this.emit('screenShareStarted', userId);
      return true;
    }
    return false;
  }

  stopScreenShare(userId: string): boolean {
    const user = this.users.get(userId);
    if (user && user.isScreenSharing) {
      user.isScreenSharing = false;
      this.emit('screenShareStopped', userId);
      return true;
    }
    return false;
  }

  setRecording(recordingId: string | null): void {
    this.state.recordingId = recordingId;
    if (recordingId) {
      this.emit('recordingStarted', recordingId);
    } else {
      this.emit('recordingStopped');
    }
  }

  kickUser(adminUserId: string, targetUserId: string): boolean {
    const admin = this.users.get(adminUserId);
    const target = this.users.get(targetUserId);

    if (!admin || !target) {
      return false;
    }

    if (admin.role !== UserRole.ADMIN && admin.role !== UserRole.MODERATOR) {
      return false;
    }

    if (admin.role !== UserRole.ADMIN && target.role === UserRole.ADMIN) {
      return false;
    }

    this.emit('userKicked', targetUserId, adminUserId);
    return true;
  }

  isEmpty(): boolean {
    return this.users.size === 0;
  }

  destroy(): void {
    this.emit('destroy', this.id);
    this.users.clear();
  }
}

export { Room };
