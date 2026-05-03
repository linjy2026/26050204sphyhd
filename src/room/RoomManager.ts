import { EventEmitter } from 'events';
import { v4 as uuidv4 } from 'uuid';
import { Room } from './Room';
import { UserRole, RoomConfig } from '../types';

class RoomManager extends EventEmitter {
  private rooms: Map<string, Room> = new Map();

  constructor() {
    super();
  }

  createRoom(
    roomName: string,
    roomId?: string,
    customConfig?: Partial<RoomConfig>
  ): Room {
    const id = roomId || uuidv4();

    if (this.rooms.has(id)) {
      throw new Error(`Room with ID ${id} already exists`);
    }

    const room = new Room(id, roomName, customConfig);

    room.on('empty', () => {
      this.emit('roomEmpty', id);
    });

    room.on('userJoined', (userId, userState) => {
      this.emit('userJoinedRoom', id, userId, userState);
    });

    room.on('userLeft', (userId, userState) => {
      this.emit('userLeftRoom', id, userId, userState);
    });

    room.on('destroy', (roomId) => {
      this.rooms.delete(roomId);
      this.emit('roomDestroyed', roomId);
    });

    this.rooms.set(id, room);
    this.emit('roomCreated', id, room);

    return room;
  }

  getRoom(roomId: string): Room | undefined {
    return this.rooms.get(roomId);
  }

  getOrCreateRoom(roomId: string, roomName?: string): Room {
    let room = this.rooms.get(roomId);
    if (!room) {
      room = this.createRoom(roomName || roomId, roomId);
    }
    return room;
  }

  removeRoom(roomId: string): boolean {
    const room = this.rooms.get(roomId);
    if (room) {
      room.destroy();
      return true;
    }
    return false;
  }

  joinRoom(
    roomId: string,
    userId: string,
    userName: string,
    role: UserRole = UserRole.PARTICIPANT,
    roomName?: string
  ) {
    const room = this.getOrCreateRoom(roomId, roomName);
    const userState = room.addUser(userId, userName, role);
    return { room, userState };
  }

  leaveRoom(roomId: string, userId: string): boolean {
    const room = this.rooms.get(roomId);
    if (room) {
      const userState = room.removeUser(userId);
      return userState !== undefined;
    }
    return false;
  }

  getRoomCount(): number {
    return this.rooms.size;
  }

  getAllRooms(): Map<string, Room> {
    return this.rooms;
  }

  getActiveRooms(): Room[] {
    const activeRooms: Room[] = [];
    this.rooms.forEach((room) => {
      if (room.getParticipantCount() > 0) {
        activeRooms.push(room);
      }
    });
    return activeRooms;
  }

  cleanupEmptyRooms(): number {
    const roomsToRemove: string[] = [];

    this.rooms.forEach((room, roomId) => {
      if (room.isEmpty()) {
        roomsToRemove.push(roomId);
      }
    });

    for (const roomId of roomsToRemove) {
      this.removeRoom(roomId);
    }

    return roomsToRemove.length;
  }

  destroyAll(): void {
    this.rooms.forEach((room) => {
      room.destroy();
    });
    this.rooms.clear();
    this.emit('allRoomsDestroyed');
  }
}

export { RoomManager };
