import {
  WebSocketGateway,
  WebSocketServer,
  SubscribeMessage,
  OnGatewayConnection,
  OnGatewayDisconnect,
  OnGatewayInit,
  ConnectedSocket,
  MessageBody,
} from '@nestjs/websockets';
import { Logger } from '@nestjs/common';
import { Server, Socket } from 'socket.io';
import { JwtService } from '@nestjs/jwt';
import { ConfigService } from '@nestjs/config';

@WebSocketGateway({
  cors: {
    origin: '*',
    credentials: true,
  },
  namespace: '/',
  pingInterval: 25000,
  pingTimeout: 20000,
  connectTimeout: 10000,
  transports: ['websocket', 'polling'],
})
export class EventsGateway implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect {
  @WebSocketServer()
  server: Server;

  private readonly logger = new Logger(EventsGateway.name);
  private connectedUsers = new Map<string, Set<string>>(); // userId → Set<socketId>

  constructor(
    private jwtService: JwtService,
    private configService: ConfigService,
  ) {}

  afterInit(server: Server) {
    // When a gateway declares `namespace: '/'`, Nest passes the Namespace
    // rather than the root Server, and only the root Server has `.adapter()`.
    // Resolve it so the Redis adapter can actually be installed.
    const io = ((server as any).server as Server) ?? server;
    // Attempt Redis adapter for multi-instance scalability
    this.initRedisAdapter(io);
    // Subscribe to worker notification events via Redis pub/sub
    this.subscribeToWorkerNotifications();
    this.logger.log('WebSocket Gateway initialized');
  }

  private async initRedisAdapter(server: Server) {
    // Keep the clients in scope so a failure to install the adapter can close
    // them again instead of leaving unused connections behind.
    let pubClient: any;
    let subClient: any;
    try {
      const redisUrl = this.configService.get<string>('redis.url');
      if (!redisUrl) return;

      const { createAdapter } = await import('@socket.io/redis-adapter');
      const { createClient } = await import('redis');

      // Managed Redis (Upstash) and the proxies in front of it routinely drop
      // idle sockets. node-redis reports that as an `error` event
      // (ECONNRESET / SocketClosedUnexpectedlyError); with no listener the
      // event is unhandled and Node terminates the process. Attach a listener
      // and reconnect with capped exponential backoff instead of a tight loop.
      pubClient = createClient({
        url: redisUrl,
        socket: {
          connectTimeout: 10_000,
          reconnectStrategy: (retries: number, cause: Error) => {
            const delay =
              Math.min(2 ** Math.min(retries, 7) * 100, 10_000) +
              Math.floor(Math.random() * 250);
            // Keep the log useful without flooding it on a long outage.
            if (retries <= 5 || retries % 12 === 0) {
              this.logger.warn(
                `Redis adapter reconnect attempt ${retries} in ${delay}ms ` +
                  `(${cause instanceof Error ? cause.message : String(cause)})`,
              );
            }
            return delay;
          },
        },
      });
      subClient = pubClient.duplicate();

      pubClient.on('error', (err: Error) =>
        this.logger.warn(`Redis adapter pub client error: ${err.message}`),
      );
      subClient.on('error', (err: Error) =>
        this.logger.warn(`Redis adapter sub client error: ${err.message}`),
      );

      await Promise.all([pubClient.connect(), subClient.connect()]);
      server.adapter(createAdapter(pubClient, subClient));

      this.logger.log('Socket.io Redis adapter enabled (multi-instance ready)');
    } catch (err: any) {
      // Do not leave unused connections behind if the adapter cannot be used.
      try { await pubClient?.quit(); } catch {}
      try { await subClient?.quit(); } catch {}
      this.logger.warn(`Redis adapter not available: ${err.message} — running single-instance mode`);
    }
  }

  /**
   * Subscribe to Redis pub/sub channel for notifications created by the worker.
   * Relays them to connected WebSocket clients so they appear in real-time
   * without requiring polling.
   */
  private async subscribeToWorkerNotifications() {
    try {
      const redisUrl = this.configService.get<string>('redis.url');
      if (!redisUrl) return;

      const IORedis = (await import('ioredis')).default;
      const subClient = new IORedis(redisUrl);

      // ioredis only logs unhandled connection errors; surface them through the
      // Nest logger too so a reset/reconnect is visible in the API logs.
      subClient.on('error', (err: Error) => {
        this.logger.warn(`Worker notification subscriber Redis error: ${err.message}`);
      });

      subClient.subscribe('notifications:new', (err) => {
        if (err) {
          this.logger.warn(`Failed to subscribe to notifications:new: ${err.message}`);
          return;
        }
        this.logger.log('Subscribed to Redis channel: notifications:new');
      });

      subClient.on('message', (_channel: string, message: string) => {
        try {
          const data = JSON.parse(message);
          const userId = data.user_id;
          const organizationId = data.organization_id || data.data?.organizationId;
          if (!userId || !organizationId) return;

          this.emitToUser(userId, 'notification:new', {
            id: data.id,
            organizationId,
            userId,
            type: data.type,
            title: data.title,
            body: data.body,
            data: data.data,
            read: false,
            createdAt: data.created_at,
          });

          if (typeof data.unread_count === 'number') {
            this.emitToUser(userId, 'notification:count', {
              count: data.unread_count,
              organizationId,
            });
          } else {
            this.emitToUser(userId, 'notification:count-increment', { organizationId });
          }
        } catch (err: any) {
          this.logger.warn(`Failed to parse notification message: ${err.message}`);
        }
      });
    } catch (err: any) {
      this.logger.warn(`Worker notification subscription failed: ${err.message}`);
    }
  }

  async handleConnection(client: Socket) {
    try {
      const token =
        client.handshake.auth?.token ||
        client.handshake.headers?.authorization?.replace('Bearer ', '');

      if (!token) {
        this.logger.warn(`Client ${client.id} connected without token — disconnecting`);
        client.emit('error', { message: 'Authentication required' });
        client.disconnect();
        return;
      }

      const payload = this.jwtService.verify(token, {
        secret: this.configService.get<string>('jwt.secret'),
      });

      const userId = payload.sub;
      const organizationId = payload.organizationId;

      client.data.userId = userId;
      client.data.organizationId = organizationId;
      client.data.role = payload.role;

      // Join personal and org rooms
      await client.join(`user:${userId}`);
      await client.join(`org:${organizationId}`);

      // Track connected users
      if (!this.connectedUsers.has(userId)) {
        this.connectedUsers.set(userId, new Set());
      }
      this.connectedUsers.get(userId)!.add(client.id);

      // Send connection confirmation with user data
      client.emit('connected', {
        userId,
        organizationId,
        socketId: client.id,
      });

      this.logger.log(`Client ${client.id} connected (user: ${userId})`);
    } catch (err: any) {
      this.logger.warn(`Client ${client.id} auth failed: ${err.message}`);
      client.emit('error', { message: 'Invalid or expired token' });
      client.disconnect();
    }
  }

  handleDisconnect(client: Socket) {
    const userId = client.data?.userId;
    if (userId && this.connectedUsers.has(userId)) {
      this.connectedUsers.get(userId)!.delete(client.id);
      if (this.connectedUsers.get(userId)!.size === 0) {
        this.connectedUsers.delete(userId);
      }
    }
    this.logger.debug(`Client ${client.id} disconnected`);
  }

  // ── Room Management ──

  @SubscribeMessage('join:project')
  async handleJoinProject(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { projectId: string },
  ) {
    if (!data?.projectId || !client.data.userId) return;
    const room = `project:${data.projectId}`;
    await client.join(room);
    client.emit('joined:project', { projectId: data.projectId });
  }

  @SubscribeMessage('leave:project')
  async handleLeaveProject(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { projectId: string },
  ) {
    if (!data?.projectId) return;
    const room = `project:${data.projectId}`;
    await client.leave(room);
    client.emit('left:project', { projectId: data.projectId });
  }

  // ── Chat Room Management ──

  @SubscribeMessage('join:chat')
  async handleJoinChat(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { channelId: string },
  ) {
    if (!data?.channelId || !client.data.userId) return;
    const room = `chat:channel:${data.channelId}`;
    await client.join(room);
    client.emit('joined:chat', { channelId: data.channelId });
  }

  @SubscribeMessage('leave:chat')
  async handleLeaveChat(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { channelId: string },
  ) {
    if (!data?.channelId) return;
    const room = `chat:channel:${data.channelId}`;
    await client.leave(room);
    client.emit('left:chat', { channelId: data.channelId });
  }

  @SubscribeMessage('chat:typing')
  handleChatTyping(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { channelId: string },
  ) {
    if (!data?.channelId || !client.data.userId) return;
    client.to(`chat:channel:${data.channelId}`).emit('chat:typing', {
      channelId: data.channelId,
      userId: client.data.userId,
    });
  }

  // ── Ping/Pong (client keepalive) ──

  @SubscribeMessage('ping')
  handlePing(@ConnectedSocket() client: Socket) {
    client.emit('pong', { ts: Date.now() });
  }

  // ── Emit Helpers ──

  emitToOrg(organizationId: string, event: string, data: any) {
    this.server.to(`org:${organizationId}`).emit(event, data);
  }

  emitToUser(userId: string, event: string, data: any) {
    this.server.to(`user:${userId}`).emit(event, data);
  }

  emitToProject(projectId: string, event: string, data: any) {
    this.server.to(`project:${projectId}`).emit(event, data);
  }

  // ── Stats ──

  getOnlineUserCount(): number {
    return this.connectedUsers.size;
  }

  isUserOnline(userId: string): boolean {
    return this.connectedUsers.has(userId);
  }
}
