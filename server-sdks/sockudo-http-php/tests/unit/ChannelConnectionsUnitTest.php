<?php

namespace unit;

use GuzzleHttp;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\TestCase;
use Sockudo\ApiErrorException;
use Sockudo\Sockudo;
use Sockudo\SockudoException;

class ChannelConnectionsUnitTest extends TestCase
{
    private $request_history = [];

    private function mockSockudo(array $responses): Sockudo
    {
        $mockHandler = new GuzzleHttp\Handler\MockHandler($responses);
        $history = GuzzleHttp\Middleware::history($this->request_history);
        $handlerStack = GuzzleHttp\HandlerStack::create($mockHandler);
        $handlerStack->push($history);
        $httpClient = new GuzzleHttp\Client(['handler' => $handlerStack]);
        return new Sockudo("auth-key", "secret", "appid", ['cluster' => 'test1'], $httpClient);
    }

    private function assertTerminateRequest(): void
    {
        self::assertEquals(1, count($this->request_history));
        $request = $this->request_history[0]['request'];
        self::assertEquals('api-test1.sockudo.com', $request->GetUri()->GetHost());
        self::assertEquals('POST', $request->GetMethod());
        self::assertEquals('/apps/appid/channels/private-room/terminate_connections', $request->GetUri()->GetPath());
        self::assertEquals('{}', (string) $request->getBody());
    }

    public function testTerminateChannelConnections(): void
    {
        $sockudo = $this->mockSockudo([new Response(200, [], '{"ok":true,"closed_connections":3}')]);
        $result = $sockudo->terminateChannelConnections("private-room");
        self::assertTrue($result->ok);
        self::assertEquals(3, $result->closed_connections);
        $this->assertTerminateRequest();
    }

    public function testTerminateChannelConnectionsAsync(): void
    {
        $sockudo = $this->mockSockudo([new Response(200, [], '{"ok":true,"closed_connections":3}')]);
        $result = $sockudo->terminateChannelConnectionsAsync("private-room")->wait();
        self::assertEquals(3, $result->closed_connections);
        $this->assertTerminateRequest();
    }

    public function testBadChannel(): void
    {
        $sockudo = $this->mockSockudo([]);
        $this->expectException(SockudoException::class);
        $sockudo->terminateChannelConnections("bad channel");
    }

    public function testBadChannelAsync(): void
    {
        $sockudo = $this->mockSockudo([]);
        $this->expectException(SockudoException::class);
        $sockudo->terminateChannelConnectionsAsync("bad channel");
    }

    public function testTerminateChannelConnectionsError(): void
    {
        $sockudo = $this->mockSockudo([new Response(500, [], "{}")]);
        $this->expectException(ApiErrorException::class);
        $sockudo->terminateChannelConnections("private-room");
    }

    public function testGetConnectionCount(): void
    {
        $sockudo = $this->mockSockudo([new Response(200, [], '{"connections":42}')]);
        $result = $sockudo->getConnectionCount();
        self::assertEquals(42, $result->connections);
        self::assertEquals(1, count($this->request_history));
        $request = $this->request_history[0]['request'];
        self::assertEquals('GET', $request->GetMethod());
        self::assertEquals('/apps/appid/connections', $request->GetUri()->GetPath());
    }

    public function testGetConnectionCountError(): void
    {
        $sockudo = $this->mockSockudo([new Response(500, [], "{}")]);
        $this->expectException(ApiErrorException::class);
        $sockudo->getConnectionCount();
    }
}
