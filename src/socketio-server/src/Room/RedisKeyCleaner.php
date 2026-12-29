<?php

declare(strict_types=1);
/**
 * This file is part of Hyperf.
 *
 * @link     https://www.hyperf.io
 * @document https://hyperf.wiki
 * @contact  group@hyperf.io
 * @license  https://github.com/hyperf/hyperf/blob/master/LICENSE
 */

namespace Hyperf\SocketIOServer\Room;

use Hyperf\Redis\Redis as HyperfRedis;
use Hyperf\Redis\RedisProxy;
use Redis;

/**
 * @internal
 */
final class RedisKeyCleaner
{
    /**
     * @param HyperfRedis|Redis|RedisProxy $redis
     */
    public static function clean(object $redis, string $targetPrefix): void
    {
        $optPrefix = $redis->getOption(Redis::OPT_PREFIX);
        $optPrefix = is_string($optPrefix) ? $optPrefix : '';
        $expectedPrefix = $optPrefix . $targetPrefix;
        $hasScanPrefix = $optPrefix !== ''
            && defined(Redis::class . '::SCAN_PREFIX')
            && (((int) $redis->getOption(Redis::OPT_SCAN)) & Redis::SCAN_PREFIX) !== 0;

        if ($hasScanPrefix && strpbrk($optPrefix, '\*?[]') !== false) {
            $pattern = self::escapeGlob($expectedPrefix) . '*';
            $cursor = '0';
            do {
                $result = $redis->rawCommand('SCAN', $cursor, 'MATCH', $pattern);
                if (! is_array($result) || count($result) < 2 || (! is_string($result[0]) && ! is_int($result[0]))) {
                    return;
                }
                [$nextCursor, $keys] = $result;
                if (is_array($keys) && ! empty($keys)) {
                    self::deleteMatchedKeys($redis, $keys, $expectedPrefix, $optPrefix);
                }
                $cursor = (string) $nextCursor;
            } while ($cursor !== '0');
            return;
        }

        $pattern = self::escapeGlob($hasScanPrefix ? $targetPrefix : $expectedPrefix) . '*';
        $iterator = null;
        while (true) {
            $keys = $redis->scan($iterator, $pattern);
            if ($keys === false) {
                return;
            }
            if (is_array($keys) && ! empty($keys)) {
                self::deleteMatchedKeys($redis, $keys, $expectedPrefix, $optPrefix);
            }
        }
    }

    private static function escapeGlob(string $value): string
    {
        return strtr($value, [
            '\\' => '\\\\',
            '*' => '\*',
            '?' => '\?',
            '[' => '\[',
            ']' => '\]',
        ]);
    }

    /**
     * @param HyperfRedis|Redis|RedisProxy $redis
     * @param array<mixed> $keys
     */
    private static function deleteMatchedKeys(
        object $redis,
        array $keys,
        string $expectedPrefix,
        string $optPrefix
    ): void {
        $optPrefixLength = strlen($optPrefix);
        $matchedKeys = [];
        foreach ($keys as $key) {
            if (! is_string($key) || ! str_starts_with($key, $expectedPrefix)) {
                continue;
            }
            $matchedKeys[] = $optPrefixLength > 0 ? substr($key, $optPrefixLength) : $key;
        }
        if (! empty($matchedKeys)) {
            $redis->del(...$matchedKeys);
        }
    }
}
