<?php

declare(strict_types=1);

namespace Sockudo\Laravel\Tests\Feature;

use Illuminate\Foundation\Auth\User;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Route;
use InvalidArgumentException;
use Sockudo\Laravel\CapabilityToken;
use Sockudo\Laravel\Facades\Sockudo;
use Sockudo\Laravel\Http\CapabilityTokenController;
use Sockudo\Laravel\Tests\TestCase;

class CapabilityTokenTest extends TestCase
{
    public function testItSignsAnHs256TokenWithTheAppSecret(): void
    {
        $issued = CapabilityToken::issue(
            'test-key',
            'test-secret',
            ['private-orders.1' => ['subscribe', 'history']],
            'user-42',
            600,
            'jti-1',
            1_700_000_000,
        );

        [$header, $claims, $signature] = explode('.', $issued['token']);

        self::assertSame(['alg' => 'HS256', 'typ' => 'JWT', 'kid' => 'test-key'], $this->decode($header));
        self::assertSame([
            'x-sockudo-capability' => ['private-orders.1' => ['subscribe', 'history']],
            'iat' => 1_700_000_000,
            'exp' => 1_700_000_600,
            'jti' => 'jti-1',
            'x-sockudo-client-id' => 'user-42',
        ], $this->decode($claims));
        self::assertSame(
            rtrim(strtr(base64_encode(hash_hmac('sha256', "{$header}.{$claims}", 'test-secret', true)), '+/', '-_'), '='),
            $signature,
        );
        self::assertSame(1_700_000_600, $issued['expires_at']);
    }

    public function testItRejectsTokensSockudoWouldRefuse(): void
    {
        $cases = [
            fn() => CapabilityToken::issue('k', 's', [], 'u'),
            fn() => CapabilityToken::issue('k', 's', ['*' => []], 'u'),
            fn() => CapabilityToken::issue('k', 's', ['*' => ['subscribe']], 'u', ttl: 86_401),
            fn() => CapabilityToken::issue('k', 's', ['*' => ['subscribe']], ''),
            fn() => CapabilityToken::issue('k', 's', ['*' => ['subscribe']], str_repeat('a', 129)),
            fn() => CapabilityToken::issue('k', 's', array_fill_keys(array_map(strval(...), range(1, 101)), ['subscribe']), 'u'),
        ];

        foreach ($cases as $case) {
            try {
                $case();
                self::fail('Expected an InvalidArgumentException.');
            } catch (InvalidArgumentException) {
                // Expected.
            }
        }

        $this->addToAssertionCount(1);
    }

    public function testTheFacadeUsesTheConnectionCredentialsAndConfiguredTtl(): void
    {
        $this->app['config']->set('sockudo.tokens.ttl', 120);

        $issued = Sockudo::capabilityToken(['*' => ['subscribe']], 'user-1');
        $claims = $this->decode(explode('.', $issued['token'])[1]);

        self::assertSame(120, $claims['exp'] - $claims['iat']);
        self::assertSame('test-key', $this->decode(explode('.', $issued['token'])[0])['kid']);
    }

    public function testTheControllerIssuesTokensForSignedInUsersOnly(): void
    {
        Route::post('/sockudo/token', CapabilityTokenController::class);
        Sockudo::capabilitiesUsing(static fn(User $user, Request $request): array => [
            "private-App.Models.User.{$user->getAuthIdentifier()}" => ['subscribe'],
        ]);

        $this->postJson('/sockudo/token')->assertForbidden();

        $user = (new User())->forceFill(['id' => 7]);
        $response = $this->actingAs($user)->postJson('/sockudo/token', ['socket_id' => '1.2', 'reason' => 'initial']);

        $response->assertOk()->assertHeader('Cache-Control', 'no-store, private');
        $claims = $this->decode(explode('.', (string) $response->json('token'))[1]);
        self::assertSame('7', $claims['x-sockudo-client-id']);
        self::assertSame(['private-App.Models.User.7' => ['subscribe']], $claims['x-sockudo-capability']);
    }

    public function testTheControllerRefusesUsersWithoutCapabilities(): void
    {
        Route::post('/sockudo/token', CapabilityTokenController::class);
        Sockudo::capabilitiesUsing(static fn(): ?array => null);

        $this->actingAs((new User())->forceFill(['id' => 7]))->postJson('/sockudo/token')->assertForbidden();
    }

    /**
     * @return array<string, mixed>
     */
    private function decode(string $segment): array
    {
        return json_decode(base64_decode(strtr($segment, '-_', '+/')), true, flags: JSON_THROW_ON_ERROR);
    }
}
