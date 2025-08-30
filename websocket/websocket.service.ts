import {Injectable, OnDestroy, Inject, InjectionToken} from '@angular/core';
import {Observable, SubscriptionLike, Subject, Observer, timer} from 'rxjs';
import {filter, map} from 'rxjs/operators';
import {WebSocketSubject, WebSocketSubjectConfig} from 'rxjs/webSocket';
import {share, distinctUntilChanged} from 'rxjs/operators';
import {IWebsocketService, IWsMessage, WebSocketConfig} from './websocket.interfaces';

export const WEBSOCKET_CONFIG = new InjectionToken<WebSocketConfig>('WebSocketConfig');

@Injectable({
  providedIn: 'root'
})
export class WebsocketService implements IWebsocketService, OnDestroy {

  private config: WebSocketSubjectConfig<IWsMessage<any>>;
  private websocketSub!: SubscriptionLike;
  private statusSub: SubscriptionLike;
  private reconnectSub!: SubscriptionLike;
  private websocket!: WebSocketSubject<IWsMessage<any>> | null;
  private connection: Subject<boolean> = new Subject<boolean>();
  private wsMessages: Subject<IWsMessage<any>>;
  private reconnectInterval: number;
  private reconnectAttempts: number;
  private reconnectCount: number = 0;
  private isConnected: boolean = false;
  private isReconnecting: boolean = false;

  public status: Observable<boolean>;

  constructor(@Inject(WEBSOCKET_CONFIG) private wsConfig: WebSocketConfig) {
    this.wsMessages = new Subject<IWsMessage<any>>();

    this.reconnectInterval = wsConfig.reconnectInterval || 5000;
    this.reconnectAttempts = wsConfig.reconnectAttempts || 10;

    this.config = {
      url: wsConfig.url,
      closeObserver: {
        next: (event: CloseEvent) => {
          console.log('WebSocket closed!', event);
          this.handleDisconnection();
        }
      },
      openObserver: {
        next: (event: Event) => {
          console.log('WebSocket connected!');
          this.handleConnection();
        }
      }
    };

    this.status = this.connection.asObservable().pipe(share(), distinctUntilChanged());
    this.statusSub = this.status.subscribe((isConnected) => {
      this.isConnected = isConnected;
    });

    this.connect();
  }

  ngOnDestroy() {
    this.websocketSub?.unsubscribe();
    this.statusSub?.unsubscribe();
    this.reconnectSub?.unsubscribe();
    this.websocket?.complete();
  }

  private handleConnection(): void {
    this.reconnectCount = 0;
    this.isReconnecting = false;
    this.connection.next(true);
  }

  private handleDisconnection(): void {
    this.websocket = null;
    this.connection.next(false);

    if (!this.isReconnecting) {
      this.scheduleReconnect();
    }
  }

  private connect(): void {
    if (this.websocket || this.isReconnecting) {
      return;
    }

    this.websocket = new WebSocketSubject(this.config);

    this.websocketSub = this.websocket.subscribe(
      (message) => this.wsMessages.next(message),
      (error: Event) => {
        console.error('WebSocket error!', error);
        this.handleDisconnection();
      },
      () => {
        console.log('WebSocket completed!');
        this.handleDisconnection();
      }
    );
  }

  private scheduleReconnect(): void {
    if (this.reconnectCount >= this.reconnectAttempts) {
      console.error('Max reconnect attempts reached');
      return;
    }
    if (this.isReconnecting) {
      return;
    }

    this.isReconnecting = true;
    this.reconnectCount++;

    const delayMs = Math.min(
      this.reconnectInterval * Math.pow(1.5, this.reconnectCount - 1),
      30000
    );

    console.log(`Reconnecting in ${delayMs}ms (attempt ${this.reconnectCount}/${this.reconnectAttempts})`);

    this.reconnectSub?.unsubscribe();
    this.reconnectSub = timer(delayMs).subscribe(() => {
      this.isReconnecting = false;
      this.connect();
    });
  }

  public on<T>(event: string): Observable<T> {
    if (event) {
      return this.wsMessages.pipe(
        filter((message: IWsMessage<T>) => message.event === event),
        map((message: IWsMessage<T>) => message.data)
      );
    }
    throw new Error('Event parameter is required');
  }

  public send(event: string, data: any = {}): void {
    if (event && this.isConnected && this.websocket) {
      try {
        this.websocket.next({event, data} as any);
      } catch (error) {
        console.error('Send error:', error);
      }
    } else {
      console.error('Send error! Not connected');
    }
  }
}
