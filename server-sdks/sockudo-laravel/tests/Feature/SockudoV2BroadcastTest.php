<?php

declare(strict_types=1);

namespace Sockudo\Laravel\Tests\Feature;

use Illuminate\Broadcasting\BroadcastEvent;
use Illuminate\Broadcasting\BroadcastException;
use Illuminate\Broadcasting\BroadcastManager;
use Illuminate\Broadcasting\Channel;
use Illuminate\Broadcasting\PrivateChannel;
use Illuminate\Contracts\Broadcasting\ShouldBroadcastNow;
use Sockudo\Laravel\Broadcasting\InteractsWithSockudo;
use Sockudo\Laravel\SockudoBroadcaster;
use Sockudo\Laravel\Tests\TestCase;
use Sockudo\Sockudo;

class SockudoV2BroadcastTest extends TestCase
{
    /**
     * @var list<array{channels: array<int, string>, event: string, data: mixed, params: array<string, mixed>}>
     */
    private array $published = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->app['config']->set('broadcasting.default', 'sockudo');

        $client = $this->createStub(Sockudo::class);
        $client->method('trigger')->willReturnCallback(function ($channels, string $event, $data, array $params = []): object {
            $this->published[] = ['channels' => $channels, 'event' => $event, 'data' => $data, 'params' => $params];

            return (object) ['ok' => true];
        });

        $broadcaster = $this->app->make(BroadcastManager::class)->connection('sockudo');
        self::assertInstanceOf(SockudoBroadcaster::class, $broadcaster);
        $broadcaster->setSockudo($client);
    }

    public function testPublicPropertyEventsCarryV2PublishParameters(): void
    {
        $event = (new OrderShipped('ord-1'))
            ->withSockudoTags(['region' => 'eu', 'priority' => 1, 'vip' => true])
            ->withSockudoHeaders(['trace' => 'abc'])
            ->sockudoEphemeral()
            ->withSockudoIdempotencyKey('order.shipped:ord-1:v1')
            ->withSockudoMessageId('msg-ord-1');
        $event->socket = '123.456';

        $this->dispatchBroadcast($event);

        self::assertCount(1, $this->published);
        self::assertSame(['private-orders.ord-1'], $this->published[0]['channels']);
        self::assertSame(['orderId' => 'ord-1'], $this->published[0]['data']);
        self::assertSame([
            'tags' => ['region' => 'eu', 'priority' => '1', 'vip' => 'true'],
            'extras' => ['headers' => ['trace' => 'abc'], 'ephemeral' => true],
            'idempotency_key' => 'order.shipped:ord-1:v1',
            'message_id' => 'msg-ord-1',
            'socket_id' => '123.456',
        ], $this->published[0]['params']);
    }

    public function testBroadcastWithEventsMergeMetadataExplicitly(): void
    {
        $this->dispatchBroadcast((new PriceTicked('BTC'))->withSockudoTags(['symbol' => 'BTC']));

        self::assertSame(['symbol' => 'BTC', 'price' => 1], $this->published[0]['data']);
        self::assertSame(['tags' => ['symbol' => 'BTC']], $this->published[0]['params']);
    }

    public function testEventsWithoutMetadataPublishExactlyAsBefore(): void
    {
        $this->dispatchBroadcast(new OrderShipped('ord-2'));

        self::assertSame(['orderId' => 'ord-2'], $this->published[0]['data']);
        self::assertSame([], $this->published[0]['params']);
    }

    public function testChunkedPublishesGetOneIdempotencyKeyPerRequest(): void
    {
        $channels = array_map(static fn(int $i): Channel => new Channel("feed-{$i}"), range(1, 150));

        $this->app->make(BroadcastManager::class)->connection('sockudo')->broadcast($channels, 'tick', [
            SockudoBroadcaster::PAYLOAD_KEY => ['idempotency_key' => 'tick:1'],
        ]);

        self::assertSame(
            [hash('sha256', 'tick:1:0'), hash('sha256', 'tick:1:1')],
            array_column(array_column($this->published, 'params'), 'idempotency_key'),
        );
    }

    public function testChunkKeysStayWithinTheKeyLengthLimit(): void
    {
        $channels = array_map(static fn(int $i): Channel => new Channel("feed-{$i}"), range(1, 101));

        $this->app->make(BroadcastManager::class)->connection('sockudo')->broadcast($channels, 'tick', [
            SockudoBroadcaster::PAYLOAD_KEY => ['idempotency_key' => str_repeat('k', 128)],
        ]);

        foreach (array_column(array_column($this->published, 'params'), 'idempotency_key') as $key) {
            self::assertLessThanOrEqual(128, strlen($key));
        }
    }

    public function testEmptyHeadersAreNotSentAsAList(): void
    {
        $this->dispatchBroadcast((new OrderShipped('ord-3'))->withSockudoHeaders([]));
        $this->app->make(BroadcastManager::class)->connection('sockudo')->broadcast(['orders'], 'test', [
            SockudoBroadcaster::PAYLOAD_KEY => ['extras' => ['headers' => [], 'ephemeral' => true]],
        ]);

        self::assertSame([], $this->published[0]['params']);
        self::assertSame(['extras' => ['ephemeral' => true]], $this->published[1]['params']);
    }

    public function testUnknownOrMalformedMetadataFailsBeforePublishing(): void
    {
        $broadcaster = $this->app->make(BroadcastManager::class)->connection('sockudo');

        foreach ([
            ['socket_id' => '1.2'],
            ['tags' => ['region' => ['eu']]],
            ['extras' => 'ephemeral'],
            ['idempotency_key' => ''],
        ] as $options) {
            try {
                $broadcaster->broadcast(['orders'], 'test', [SockudoBroadcaster::PAYLOAD_KEY => $options]);
                self::fail('Expected a BroadcastException for ' . json_encode($options));
            } catch (BroadcastException) {
                // Expected.
            }
        }

        self::assertSame([], $this->published);
    }

    private function dispatchBroadcast(object $event): void
    {
        (new BroadcastEvent($event))->handle($this->app->make(BroadcastManager::class));
    }
}

final class OrderShipped implements ShouldBroadcastNow
{
    use InteractsWithSockudo;

    public ?string $socket = null;

    public function __construct(public string $orderId) {}

    public function broadcastOn(): PrivateChannel
    {
        return new PrivateChannel("orders.{$this->orderId}");
    }
}

final class PriceTicked implements ShouldBroadcastNow
{
    use InteractsWithSockudo;

    public function __construct(private string $symbol) {}

    public function broadcastOn(): Channel
    {
        return new Channel("prices.{$this->symbol}");
    }

    /**
     * @return array<string, mixed>
     */
    public function broadcastWith(): array
    {
        return $this->sockudoPayload(['symbol' => $this->symbol, 'price' => 1]);
    }
}
