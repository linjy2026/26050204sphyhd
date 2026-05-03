import { EventEmitter } from 'events';
import { WebSocket, WebSocketServer } from 'ws';
import { v4 as uuidv4 } from 'uuid';
import { SignalingMessage, SignalingMessageType } from '../types';
import { config } from '../config';

interface WebSocketConnection {
  id: string;
  socket: WebSocket;
  userId: string | null;
  roomId: string | null;
  createdAt: number;
}

class SignalingServer extends EventEmitter {
  private wss: WebSocketServer;
  private connections: Map<string, WebSocketConnection> = new Map();
  private isRunning: boolean = false;

  constructor() {
    super();
    this.wss = new WebSocketServer({ 
      port: config.server.wsPort,
      perMessageDeflate: {
        zlibDeflateOptions: {
          level: 1,
          memLevel: 7,
        },
        zlibInflateOptions: {
          windowBits: 14,
        },
        clientNoContextTakeover: true,
        serverNoContextTakeover: true,
        serverMaxWindowBits: 10,
        concurrencyLimit: 10,
        threshold: 1024,
      },
    });
  }

  start(): void {
    if (this.isRunning) {
      console.warn('Signaling server is already running');
      return;
    }

    this.wss.on('listening', () => {
      console.log(`Signaling server listening on port ${config.server.wsPort}`);
      this.isRunning = true;
      this.emit('listening');
    });

    this.wss.on('connection', (socket: WebSocket) => {
      this.handleConnection(socket);
    });

    this.wss.on('error', (error: Error) => {
      console.error('WebSocket server error:', error);
      this.emit('error', error);
    });
  }

  stop(): void {
    if (!this.isRunning) {
      return;
    }

    this.wss.close(() => {
      console.log('Signaling server stopped');
      this.isRunning = false;
      this.emit('close');
    });

    // 关闭所有连接
    this.connections.forEach((conn) => {
      conn.socket.close(1001, 'Server shutting down');
    });
    this.connections.clear();
  }

  private handleConnection(socket: WebSocket): void {
    const connectionId = uuidv4();
    const connection: WebSocketConnection = {
      id: connectionId,
      socket,
      userId: null,
      roomId: null,
      createdAt: Date.now(),
    };

    this.connections.set(connectionId, connection);
    console.log(`New WebSocket connection: ${connectionId}`);
    this.emit('connection', connectionId, socket);

    socket.on('message', (data: Buffer) => {
      this.handleMessage(connectionId, data);
    });

    socket.on('close', (code: number, reason: string) => {
      console.log(`WebSocket connection closed: ${connectionId}, code: ${code}, reason: ${reason}`);
      this.handleDisconnection(connectionId);
    });

    socket.on('error', (error: Error) => {
      console.error(`WebSocket connection error: ${connectionId}`, error);
      this.emit('connectionError', connectionId, error);
    });

    socket.on('ping', (data: Buffer) => {
      socket.pong(data);
    });
  }

  private handleMessage(connectionId: string, data: Buffer): void {
    const connection = this.connections.get(connectionId);
    if (!connection) {
      console.warn(`Received message for unknown connection: ${connectionId}`);
      return;
    }

    try {
      const message: SignalingMessage = JSON.parse(data.toString('utf-8'));
      
      // 验证消息格式
      if (!message.type) {
        this.sendError(connection.socket, message.transactionId || '', 'Invalid message format: missing type');
        return;
      }

      // 发出消息事件供上层处理
      this.emit('message', connectionId, message, connection);
      
    } catch (error) {
      console.error(`Error parsing message from ${connectionId}:`, error);
      this.sendError(connection.socket, '', 'Invalid JSON message');
    }
  }

  private handleDisconnection(connectionId: string): void {
    const connection = this.connections.get(connectionId);
    if (!connection) {
      return;
    }

    this.emit('disconnection', connectionId, connection);
    this.connections.delete(connectionId);
  }

  sendMessage(socket: WebSocket, message: SignalingMessage): void {
    if (socket.readyState !== WebSocket.OPEN) {
      console.warn('Cannot send message: WebSocket is not open');
      return;
    }

    try {
      const jsonMessage = JSON.stringify(message);
      socket.send(jsonMessage, (error) => {
        if (error) {
          console.error('Error sending message:', error);
        }
      });
    } catch (error) {
      console.error('Error serializing message:', error);
    }
  }

  sendResponse(socket: WebSocket, transactionId: string, data: unknown): void {
    const response: SignalingMessage = {
      type: 'response',
      transactionId,
      data,
    };
    this.sendMessage(socket, response);
  }

  sendError(socket: WebSocket, transactionId: string, error: string): void {
    const errorMessage: SignalingMessage = {
      type: 'error',
      transactionId,
      data: { message: error },
    };
    this.sendMessage(socket, errorMessage);
  }

  broadcastToRoom(roomId: string, message: SignalingMessage, excludeConnectionId?: string): void {
    this.connections.forEach((conn) => {
      if (conn.roomId === roomId && conn.id !== excludeConnectionId) {
        this.sendMessage(conn.socket, message);
      }
    });
  }

  getConnection(connectionId: string): WebSocketConnection | undefined {
    return this.connections.get(connectionId);
  }

  getConnectionsByRoomId(roomId: string): WebSocketConnection[] {
    const connections: WebSocketConnection[] = [];
    this.connections.forEach((conn) => {
      if (conn.roomId === roomId) {
        connections.push(conn);
      }
    });
    return connections;
  }

  getConnectionsByUserId(userId: string): WebSocketConnection[] {
    const connections: WebSocketConnection[] = [];
    this.connections.forEach((conn) => {
      if (conn.userId === userId) {
        connections.push(conn);
      }
    });
    return connections;
  }

  setConnectionRoom(connectionId: string, roomId: string | null): void {
    const connection = this.connections.get(connectionId);
    if (connection) {
      connection.roomId = roomId;
    }
  }

  setConnectionUser(connectionId: string, userId: string | null): void {
    const connection = this.connections.get(connectionId);
    if (connection) {
      connection.userId = userId;
    }
  }

  isServerRunning(): boolean {
    return this.isRunning;
  }
}

export { SignalingServer };
