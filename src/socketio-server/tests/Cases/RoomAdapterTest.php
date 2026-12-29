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

namespace HyperfTest\SocketIOServer\Cases;

use Hyperf\Config\Config;
use Hyperf\Context\ApplicationContext;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Coroutine\WaitGroup;
use Hyperf\Di\Container;
use Hyperf\Framework\Logger\StdoutLogger;
use Hyperf\Pool\Channel;
use Hyperf\Pool\LowFrequencyInterface;
use Hyperf\Pool\PoolOption;
use Hyperf\Redis\Frequency;
use Hyperf\Redis\Pool\PoolFactory;
use Hyperf\Redis\Pool\RedisPool;
use Hyperf\Redis\RedisFactory;
use Hyperf\Redis\RedisProxy;
use Hyperf\SocketIOServer\NamespaceInterface;
use Hyperf\SocketIOServer\Room\MemoryAdapter;
use Hyperf\SocketIOServer\Room\RedisAdapter;
use Hyperf\SocketIOServer\SidProvider\LocalSidProvider;
use Hyperf\WebSocketServer\Sender;
use Mix\Redis\Subscriber\Subscriber;
use Mockery;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\Attributes\DataProvider;
use Psr\Container\ContainerInterface;
use Redis;
use Throwable;

/**
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class RoomAdapterTest extends AbstractTestCase
{
    public function testMemoryAdapter()
    {
        $sidProvider = new LocalSidProvider();
        $server = Mockery::Mock(Sender::class);
        $server->shouldReceive('pushFrame')->twice();
        $room = new MemoryAdapter($server, $sidProvider);
        $room->add('42', 'universe', '42');
        $room->add('43', 'universe', '43');
        $this->assertContains('universe', $room->clientRooms('43'));
        $this->assertContains('43', $room->clientRooms('43'));
        $this->assertContains('42', $room->clientRooms('42'));
        $this->assertContains('universe', $room->clientRooms('42'));
        $this->assertContains('42', $room->clients('universe'));
        $this->assertContains('43', $room->clients('universe'));
        $room->broadcast('', ['rooms' => ['universe']]);
        $room->del('42', 'universe');
        $this->assertContains('42', $room->clientRooms('42'));
        $this->assertNotContains('universe', $room->clientRooms('42'));
        $this->assertNotEmpty($room->clientRooms('42'));
        $room->del('43');
        $this->assertNotContains('43', $room->clientRooms('43'));
        $this->assertNotContains('universe', $room->clientRooms('43'));
        $this->assertEmpty($room->clientRooms('43'));
        $room->broadcast('', ['rooms' => ['universe']]);
    }

    public function testDelFromEmptyRoom()
    {
        $sidProvider = new LocalSidProvider();
        $server = Mockery::Mock(Sender::class);
        $room = new MemoryAdapter($server, $sidProvider);
        $room->del('111');

        $nsp = Mockery::Mock(NamespaceInterface::class);
        $nsp->shouldReceive('getNamespace')->andReturn('test');
        $redis = $this->getRedis();
        $server = Mockery::Mock(Sender::class);
        $sidProvider = new LocalSidProvider();
        $room = new RedisAdapter($redis, $server, $nsp, $sidProvider);
        $room->del('111');

        $this->assertTrue(true);
    }

    public function testRedisAdapter()
    {
        $nsp = Mockery::Mock(NamespaceInterface::class);
        $nsp->shouldReceive('getNamespace')->andReturn('test');
        $redis = $this->getRedis();
        $server = Mockery::Mock(Sender::class);
        $server->shouldReceive('pushFrame')->twice();
        $sidProvider = new LocalSidProvider();
        $room = new RedisAdapter($redis, $server, $nsp, $sidProvider);
        $room->add('42', 'universe', '42');
        $room->add('43', 'universe', '43');
        $this->assertContains('universe', $room->clientRooms('43'));
        $this->assertContains('43', $room->clientRooms('43'));
        $this->assertContains('42', $room->clientRooms('42'));
        $this->assertContains('universe', $room->clientRooms('42'));
        $this->assertContains('42', $room->clients('universe'));
        $this->assertContains('43', $room->clients('universe'));
        $room->broadcast('', ['rooms' => ['universe'], 'flag' => ['local' => true]]);
        $room->del('42', 'universe');
        $this->assertContains('42', $room->clientRooms('42'));
        $this->assertNotContains('universe', $room->clientRooms('42'));
        $this->assertNotEmpty($room->clientRooms('42'));
        $room->del('43');
        $this->assertNotContains('43', $room->clientRooms('43'));
        $this->assertNotContains('universe', $room->clientRooms('43'));
        $this->assertEmpty($room->clientRooms('43'));
        $room->broadcast('', ['rooms' => ['universe'], 'flag' => ['local' => true]]);
        $room->cleanUp();
        $this->assertNotContains('42', $room->clientRooms('42'));

        // Test empty room
        try {
            $room->del('non-exist');
        } catch (Throwable $t) {
            $this->assertTrue(false);
        }

        // Test Ephemeral
        $room->setTtl(1);
        $room->add('expired', 'foo');
        usleep(1000);
        $room->cleanUpExpiredOnce();
        $this->assertNotContains('expired', $room->clients('foo'));

        $room->setTtl(100000);
        $room->add('not_expired', 'foo');
        $room->cleanUpExpiredOnce();
        $this->assertContains('not_expired', $room->clients('foo'));

        // TODO: The latest swoole cannot support sleep time < 1ms
        $room->setTtl(2);
        $room->add('renewed', 'foo');
        $room->renew('renewed');
        usleep(500);
        $room->cleanUpExpiredOnce();
        $this->assertContains('renewed', $room->clients('foo'));

        $room->renew('not_exist');
        $room->cleanUpExpiredOnce();
        $this->assertNotContains('not_exist', $room->clients('foo'));
    }

    #[DataProvider('cleanUpPrefixOptionsProvider')]
    public function testRedisAdapterCleanUpWithPrefixOptions(string $prefix, array $options): void
    {
        $this->runInCoroutine(function () use ($prefix, $options) {
            $db = 2;
            $raw = new Redis();
            $raw->connect('127.0.0.1', 6379);
            $raw->select($db);

            $previousContainer = ApplicationContext::hasContainer() ? ApplicationContext::getContainer() : null;
            $targetNsp = '/test_7769_adapter_chat';
            $similarNsp = '/test_7769_adapter_chat2';
            $otherNsp = '/test_7769_adapter_other';
            $roomNameWithPrefix = $prefix . 'universe';

            $redisFactory = $this->getRedis($options, $db);
            $server = Mockery::mock(Sender::class);
            $sidProvider = new LocalSidProvider();

            $nsp = Mockery::mock(NamespaceInterface::class);
            $nsp->shouldReceive('getNamespace')->andReturn($targetNsp);
            $similarNamespace = Mockery::mock(NamespaceInterface::class);
            $similarNamespace->shouldReceive('getNamespace')->andReturn($similarNsp);
            $otherNamespace = Mockery::mock(NamespaceInterface::class);
            $otherNamespace->shouldReceive('getNamespace')->andReturn($otherNsp);

            $room = new RedisAdapter($redisFactory, $server, $nsp, $sidProvider);
            $similarRoom = new RedisAdapter($redisFactory, $server, $similarNamespace, $sidProvider);
            $otherRoom = new RedisAdapter($redisFactory, $server, $otherNamespace, $sidProvider);

            $rawKeysToCleanup = [
                "{$prefix}ws:{$targetNsp}:fds:42",
                "{$prefix}ws:{$targetNsp}:rooms:{$roomNameWithPrefix}",
                "{$prefix}ws:{$targetNsp}:rooms:42",
                "{$prefix}ws:{$targetNsp}:stat",
                "{$prefix}ws:{$targetNsp}:expire",
                "{$prefix}ws:{$similarNsp}:fds:88",
                "{$prefix}ws:{$similarNsp}:rooms:similar",
                "{$prefix}ws:{$similarNsp}:stat",
                "{$prefix}ws:{$similarNsp}:expire",
                "{$prefix}ws:{$otherNsp}:fds:99",
                "{$prefix}ws:{$otherNsp}:rooms:keep",
                "{$prefix}ws:{$otherNsp}:stat",
                "{$prefix}ws:{$otherNsp}:expire",
                "test_7769_foreign:ws:{$targetNsp}:stat",
            ];

            try {
                $room->add('42', $roomNameWithPrefix, '42');
                $similarRoom->add('88', 'similar');
                $otherRoom->add('99', 'keep');
                $raw->set("test_7769_foreign:ws:{$targetNsp}:stat", '1');

                $this->assertContains($roomNameWithPrefix, $room->clientRooms('42'));
                $this->assertContains('42', $room->clients($roomNameWithPrefix));

                $room->cleanUp();

                $this->assertEmpty($room->clientRooms('42'));
                $this->assertEmpty($room->clients($roomNameWithPrefix));
                $this->assertEmpty($room->clients());
                $this->assertSame(0, $raw->exists("{$prefix}ws:{$targetNsp}:expire"));
                $this->assertSame(0, $raw->exists("{$prefix}ws:{$targetNsp}:stat"));

                // Keys from similar/other namespaces and other prefixes must remain untouched.
                $this->assertContains('similar', $similarRoom->clientRooms('88'));
                $this->assertSame(1, $raw->exists("{$prefix}ws:{$similarNsp}:stat"));
                $this->assertContains('keep', $otherRoom->clientRooms('99'));
                $this->assertSame(1, $raw->exists("test_7769_foreign:ws:{$targetNsp}:stat"));
            } finally {
                $raw->del(...$rawKeysToCleanup);
                if ($previousContainer instanceof ContainerInterface) {
                    ApplicationContext::setContainer($previousContainer);
                }
            }
        });
    }

    public static function cleanUpPrefixOptionsProvider(): array
    {
        $cases = [
            'prefix without scan option' => [
                'test_7769_adapter_noprefix:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_noprefix:'],
            ],
            'prefix with SCAN_RETRY' => [
                'test_7769_adapter_scanretry:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_scanretry:', Redis::OPT_SCAN => Redis::SCAN_RETRY],
            ],
            'prefix matching ws:' => [
                'ws:',
                [Redis::OPT_PREFIX => 'ws:'],
            ],
            'numeric string prefix 0' => [
                '0',
                [Redis::OPT_PREFIX => '0'],
            ],
            'empty prefix option' => [
                '',
                [Redis::OPT_PREFIX => ''],
            ],
            'no prefix option' => [
                '',
                [],
            ],
        ];

        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $cases['prefix with SCAN_PREFIX'] = [
                'test_7769_adapter_scanprefix:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_scanprefix:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
            $cases['prefix matching ws: with SCAN_PREFIX'] = [
                'ws:',
                [Redis::OPT_PREFIX => 'ws:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
        }

        return $cases;
    }

    #[DataProvider('cleanUpRootNamespaceOptionsProvider')]
    public function testRedisAdapterCleanUpRootNamespaceDoesNotDeleteOtherNamespaces(string $prefix, array $options): void
    {
        $this->runInCoroutine(function () use ($prefix, $options) {
            $db = 2;
            $raw = new Redis();
            $raw->connect('127.0.0.1', 6379);
            $raw->select($db);
            $previousContainer = ApplicationContext::hasContainer() ? ApplicationContext::getContainer() : null;

            $redisFactory = $this->getRedis($options, $db);
            $server = Mockery::mock(Sender::class);
            $sidProvider = new LocalSidProvider();

            $rootNsp = Mockery::mock(NamespaceInterface::class);
            $rootNsp->shouldReceive('getNamespace')->andReturn('/');
            $chatNsp = Mockery::mock(NamespaceInterface::class);
            $chatNsp->shouldReceive('getNamespace')->andReturn('/test_7769_adapter_chat');

            $rootRoom = new RedisAdapter($redisFactory, $server, $rootNsp, $sidProvider);
            $chatRoom = new RedisAdapter($redisFactory, $server, $chatNsp, $sidProvider);

            try {
                $rootRoom->add('10', 'root_room');
                $chatRoom->add('20', 'chat_room');

                $rootRoom->cleanUp();

                $this->assertEmpty($rootRoom->clientRooms('10'));
                $this->assertSame(0, $raw->exists("{$prefix}ws:/:stat"));
                $this->assertContains('chat_room', $chatRoom->clientRooms('20'));
                $this->assertSame(1, $raw->exists("{$prefix}ws:/test_7769_adapter_chat:stat"));
            } finally {
                $raw->del(
                    "{$prefix}ws:/:fds:10",
                    "{$prefix}ws:/:rooms:root_room",
                    "{$prefix}ws:/:stat",
                    "{$prefix}ws:/:expire",
                    "{$prefix}ws:/test_7769_adapter_chat:fds:20",
                    "{$prefix}ws:/test_7769_adapter_chat:rooms:chat_room",
                    "{$prefix}ws:/test_7769_adapter_chat:stat",
                    "{$prefix}ws:/test_7769_adapter_chat:expire",
                );
                if ($previousContainer instanceof ContainerInterface) {
                    ApplicationContext::setContainer($previousContainer);
                }
            }
        });
    }

    public static function cleanUpRootNamespaceOptionsProvider(): array
    {
        $cases = [
            'no prefix' => ['', []],
            'prefix without scan option' => ['test_7769_adapter_root:', [Redis::OPT_PREFIX => 'test_7769_adapter_root:']],
        ];

        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $cases['prefix with SCAN_PREFIX'] = [
                'test_7769_adapter_root_sp:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_root_sp:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
        }

        return $cases;
    }

    #[DataProvider('cleanUpGlobPrefixOptionsProvider')]
    public function testRedisAdapterCleanUpWithGlobMetacharacterPrefixes(string $prefix, array $options, array $preserveRawKeys): void
    {
        $this->runInCoroutine(function () use ($prefix, $options, $preserveRawKeys) {
            $db = 2;
            $raw = new Redis();
            $raw->connect('127.0.0.1', 6379);
            $raw->select($db);
            $previousContainer = ApplicationContext::hasContainer() ? ApplicationContext::getContainer() : null;

            $targetNsp = '/test_7769_adapter_chat';
            $redisFactory = $this->getRedis($options, $db);
            $nsp = Mockery::mock(NamespaceInterface::class);
            $nsp->shouldReceive('getNamespace')->andReturn($targetNsp);

            $room = new RedisAdapter($redisFactory, Mockery::mock(Sender::class), $nsp, new LocalSidProvider());

            $cleanupKeys = array_merge($preserveRawKeys, [
                "{$prefix}ws:{$targetNsp}:fds:60",
                "{$prefix}ws:{$targetNsp}:rooms:r1",
                "{$prefix}ws:{$targetNsp}:stat",
                "{$prefix}ws:{$targetNsp}:expire",
            ]);

            try {
                $room->add('60', 'r1');
                foreach ($preserveRawKeys as $rawKey) {
                    $raw->set($rawKey, '1');
                }

                $room->cleanUp();

                $this->assertEmpty($room->clientRooms('60'));
                $this->assertSame(0, $raw->exists("{$prefix}ws:{$targetNsp}:stat"));
                foreach ($preserveRawKeys as $rawKey) {
                    $this->assertSame(1, $raw->exists($rawKey), "Expected {$rawKey} to be preserved.");
                }
            } finally {
                $raw->del(...$cleanupKeys);
                if ($previousContainer instanceof ContainerInterface) {
                    ApplicationContext::setContainer($previousContainer);
                }
            }
        });
    }

    public static function cleanUpGlobPrefixOptionsProvider(): array
    {
        $targetNsp = '/test_7769_adapter_chat';
        $cases = [
            'bracket prefix default scan' => [
                '[test_7769_adapter_app]:',
                [Redis::OPT_PREFIX => '[test_7769_adapter_app]:'],
                [
                    "t:ws:{$targetNsp}:stat",
                    "[test_7769_adapter_app]:ws:{$targetNsp}2:stat",
                ],
            ],
            'wildcard app*: default scan' => [
                'test_7769_adapter_app*:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_app*:'],
                [
                    "test_7769_adapter_app*:appX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_appX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_app*:ws:{$targetNsp}2:stat",
                ],
            ],
            'wildcard p*: default scan' => [
                'test_7769_adapter_p*:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_p*:'],
                [
                    "test_7769_adapter_pX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_p*:pX:ws:{$targetNsp}:stat",
                ],
            ],
            'question and backslash prefix default scan' => [
                'test_7769_adapter_q?\:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_q?\:'],
                [
                    "test_7769_adapter_qA\\:ws:{$targetNsp}:stat",
                ],
            ],
        ];

        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $cases['bracket prefix with SCAN_PREFIX'] = [
                '[test_7769_adapter_app_sp]:',
                [Redis::OPT_PREFIX => '[test_7769_adapter_app_sp]:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "t:ws:{$targetNsp}:stat",
                    "[test_7769_adapter_app_sp]:ws:{$targetNsp}2:stat",
                ],
            ];
            $cases['wildcard app*: with SCAN_PREFIX'] = [
                'test_7769_adapter_app_sp*:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_app_sp*:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_adapter_app_sp*:appX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_app_spX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_app_sp*:ws:{$targetNsp}2:stat",
                ],
            ];
            $cases['wildcard p*: with SCAN_PREFIX'] = [
                'test_7769_adapter_p_sp*:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_p_sp*:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_adapter_p_spX:ws:{$targetNsp}:stat",
                    "test_7769_adapter_p_sp*:pX:ws:{$targetNsp}:stat",
                ],
            ];
            $cases['question and backslash prefix with SCAN_PREFIX'] = [
                'test_7769_adapter_q_sp?\:',
                [Redis::OPT_PREFIX => 'test_7769_adapter_q_sp?\:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_adapter_q_spA\\:ws:{$targetNsp}:stat",
                ],
            ];
        }

        return $cases;
    }

    public function testRedisAdapterCleanUpWithCombinedScanRetryAndScanPrefixBitmask(): void
    {
        if (! defined(Redis::class . '::SCAN_PREFIX')) {
            $this->markTestSkipped('Redis::SCAN_PREFIX requires phpredis >= 5.3.0.');
        }

        $this->runInCoroutine(function () {
            $db = 2;
            $prefix = 'test_7769_adapter_combined:';
            $targetNsp = '/test_7769_adapter_bitmask';
            $roomName = $prefix . 'room';
            $previousContainer = ApplicationContext::hasContainer() ? ApplicationContext::getContainer() : null;

            $redisFactory = $this->getRedis([Redis::OPT_PREFIX => $prefix], $db, 1);
            $redis = $redisFactory->get('default');
            $redis->setOption(Redis::OPT_SCAN, Redis::SCAN_RETRY);
            $redis->setOption(Redis::OPT_SCAN, Redis::SCAN_PREFIX);

            $this->assertSame(Redis::SCAN_RETRY | Redis::SCAN_PREFIX, $redis->getOption(Redis::OPT_SCAN));

            $nsp = Mockery::mock(NamespaceInterface::class);
            $nsp->shouldReceive('getNamespace')->andReturn($targetNsp);

            $room = new RedisAdapter($redisFactory, Mockery::mock(Sender::class), $nsp, new LocalSidProvider());

            $raw = new Redis();
            $raw->connect('127.0.0.1', 6379);
            $raw->select($db);

            try {
                $room->add('50', $roomName);
                $this->assertContains($roomName, $room->clientRooms('50'));

                $room->cleanUp();

                $this->assertEmpty($room->clientRooms('50'));
                $this->assertEmpty($room->clients($roomName));
                $this->assertSame(0, $raw->exists("{$prefix}ws:{$targetNsp}:stat"));
                $this->assertSame(0, $raw->exists("{$prefix}ws:{$targetNsp}:expire"));
            } finally {
                $raw->del(
                    "{$prefix}ws:{$targetNsp}:fds:50",
                    "{$prefix}ws:{$targetNsp}:rooms:{$roomName}",
                    "{$prefix}ws:{$targetNsp}:stat",
                    "{$prefix}ws:{$targetNsp}:expire",
                );
                if ($previousContainer instanceof ContainerInterface) {
                    ApplicationContext::setContainer($previousContainer);
                }
            }
        });
    }

    public function testRedisAdapterCleanUpWhenGetOptionPrefixReturnsFalseOrNull(): void
    {
        foreach ([false, null, ''] as $optPrefixValue) {
            $redis = Mockery::mock(RedisProxy::class);
            $redis->shouldReceive('getOption')->once()->with(Redis::OPT_PREFIX)->andReturn($optPrefixValue);
            $redis->shouldNotReceive('getOption')->with(Redis::OPT_SCAN);
            $redis->shouldReceive('scan')
                ->once()
                ->with(null, 'ws:/test_7769_adapter_mock:*')
                ->andReturnUsing(function (&$iterator) {
                    $iterator = 0;
                    return ['ws:/test_7769_adapter_mock:stat'];
                });
            $redis->shouldReceive('del')->once()->with('ws:/test_7769_adapter_mock:stat')->andReturn(1);
            $redis->shouldReceive('scan')
                ->once()
                ->with(0, 'ws:/test_7769_adapter_mock:*')
                ->andReturn(false);

            $redisFactory = Mockery::mock(RedisFactory::class);
            $redisFactory->shouldReceive('get')->with('default')->andReturn($redis);

            $nsp = Mockery::mock(NamespaceInterface::class);
            $nsp->shouldReceive('getNamespace')->andReturn('/test_7769_adapter_mock');

            $room = new RedisAdapter($redisFactory, Mockery::mock(Sender::class), $nsp, new LocalSidProvider());
            $room->cleanUp();
        }

        $this->assertTrue(true);
    }

    public function testRedisAdapterCleanUpFiltersUnmatchedKeysAndSkipsDelWhenBatchIsEmpty(): void
    {
        $redis = Mockery::mock(RedisProxy::class);
        $redis->shouldReceive('getOption')->once()->with(Redis::OPT_PREFIX)->andReturn('app:');
        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $redis->shouldReceive('getOption')->once()->with(Redis::OPT_SCAN)->andReturn(0);
        }
        $redis->shouldReceive('scan')
            ->once()
            ->with(null, 'app:ws:/chat:*')
            ->andReturnUsing(function (&$iterator) {
                $iterator = 1;
                return [
                    'other:ws:/chat:stat',
                    'app:ws:/chat2:stat',
                    'app:other:ws:/chat:stat',
                ];
            });
        $redis->shouldReceive('scan')
            ->once()
            ->with(1, 'app:ws:/chat:*')
            ->andReturnUsing(function (&$iterator) {
                $iterator = 0;
                return [
                    'app:ws:/chat:stat',
                    'app:ws:/chat2:stat',
                    'foreign:ws:/chat:stat',
                ];
            });
        $redis->shouldReceive('del')->once()->with('ws:/chat:stat')->andReturn(1);
        $redis->shouldReceive('scan')
            ->once()
            ->with(0, 'app:ws:/chat:*')
            ->andReturn(false);

        $redisFactory = Mockery::mock(RedisFactory::class);
        $redisFactory->shouldReceive('get')->with('default')->andReturn($redis);

        $nsp = Mockery::mock(NamespaceInterface::class);
        $nsp->shouldReceive('getNamespace')->andReturn('/chat');

        $room = new RedisAdapter($redisFactory, Mockery::mock(Sender::class), $nsp, new LocalSidProvider());
        $room->cleanUp();

        $this->assertTrue(true);
    }

    private function getRedis($options = [], int $db = 0, int $maxConnections = 30)
    {
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->once()->with(ConfigInterface::class)->andReturn(new Config([
            'redis' => [
                'default' => [
                    'host' => 'localhost',
                    'auth' => null,
                    'port' => 6379,
                    'db' => $db,
                    'options' => $options,
                    'pool' => [
                        'min_connections' => 1,
                        'max_connections' => $maxConnections,
                        'connect_timeout' => 10.0,
                        'wait_timeout' => 3.0,
                        'heartbeat' => -1,
                        'max_idle_time' => 60,
                    ],
                ],
            ],
        ]));
        $frequency = Mockery::mock(LowFrequencyInterface::class);
        $frequency->shouldReceive('isLowFrequency')->andReturn(false);
        $subscriber = Mockery::mock(Subscriber::class);
        $subscriber->shouldReceive('subscribe')->withAnyArgs()->andReturn();
        $subscriber->shouldReceive('channel')->andReturn(false);
        $container->shouldReceive('has')->andReturn(false);
        $container->shouldReceive('get')->with(StdoutLoggerInterface::class)->andReturn(new StdoutLogger(new Config([])));
        $container->shouldReceive('get')->with(Subscriber::class)->andReturn($subscriber);
        $container->shouldReceive('make')->with(Frequency::class, Mockery::any())->andReturn($frequency);
        $container->shouldReceive('make')->with(Channel::class, ['size' => $maxConnections])->andReturn(new Channel($maxConnections));
        $container->shouldReceive('make')->with(PoolOption::class, Mockery::any())->andReturnUsing(function ($class, $args) {
            return new PoolOption(...array_values($args));
        });
        ApplicationContext::setContainer($container);
        $pool = new RedisPool($container, 'default');
        $container->shouldReceive('make')->with(RedisPool::class, ['name' => 'default'])->andReturn($pool);
        $factory = new PoolFactory($container);
        $mock = Mockery::mock(RedisFactory::class);
        $mock->shouldReceive('get')->andReturn(new RedisProxy($factory, 'default'));
        return $mock;
    }

    private function runInCoroutine(callable $callback): void
    {
        $throwable = null;
        $wg = new WaitGroup();
        $wg->add();
        Coroutine::create(static function () use ($callback, &$throwable, $wg) {
            try {
                $callback();
            } catch (Throwable $e) {
                $throwable = $e;
            } finally {
                $wg->done();
            }
        });
        $wg->wait();
        if ($throwable !== null) {
            throw $throwable;
        }
    }
}
