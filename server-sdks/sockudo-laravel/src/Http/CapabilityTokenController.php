<?php

declare(strict_types=1);

namespace Sockudo\Laravel\Http;

use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Sockudo\Laravel\SockudoManager;
use Symfony\Component\HttpKernel\Exception\AccessDeniedHttpException;

/**
 * Issues Protocol V2 capability tokens to signed-in users.
 *
 * Register it behind your authentication middleware, and grant channels with
 * Sockudo::capabilitiesUsing(). Point the client's `authUrl` at the route.
 */
final class CapabilityTokenController
{
    public function __construct(private readonly SockudoManager $sockudo) {}

    public function __invoke(Request $request): JsonResponse
    {
        $user = $request->user();

        if ($user === null) {
            throw new AccessDeniedHttpException();
        }

        $capability = $this->sockudo->capabilitiesFor($user, $request);

        if ($capability === null || $capability === []) {
            throw new AccessDeniedHttpException();
        }

        $clientId = method_exists($user, 'getAuthIdentifierForBroadcasting')
            ? $user->getAuthIdentifierForBroadcasting()
            : $user->getAuthIdentifier();

        $issued = $this->sockudo->capabilityToken($capability, (string) $clientId);

        return new JsonResponse(['token' => $issued['token'], 'expiresAt' => $issued['expires_at']], 200, [
            'Cache-Control' => 'no-store',
        ]);
    }
}
