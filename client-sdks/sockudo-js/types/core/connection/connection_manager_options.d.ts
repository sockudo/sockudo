import Timeline from '../timeline/timeline';
import Strategy from '../strategies/strategy';
interface ConnectionManagerOptions {
    timeline: Timeline;
    getStrategy: (StrategyOptions: any) => Strategy;
    unavailableTimeout: number;
    pongTimeout: number;
    activityTimeout: number;
    useTLS: boolean;
    maxReconnectAttempts: number | null;
    maxReconnectGapInSeconds: number;
    reconnectJitter: number;
    retryJitterMs?: number;
    beforeConnect?: (reason: 'initial' | 'reconnect') => void | Promise<void>;
    onBeforeConnectAborted?: () => void;
    onDisconnect?: () => void;
}
export default ConnectionManagerOptions;
