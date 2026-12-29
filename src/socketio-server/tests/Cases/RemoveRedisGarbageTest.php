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
use Hyperf\SocketIOServer\Command\RemoveRedisGarbage;
use Mockery;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\Attributes\DataProvider;
use Psr\Container\ContainerInterface;
use Redis;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\NullOutput;
use Throwable;

/**
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class RemoveRedisGarbageTest extends AbstractTestCase
{
    private const TEST_DB = 2;

    /**
     * @var string[]
     */
    private array $rawKeysToCleanup = [];

    private ?ContainerInterface $previousContainer = null;

    protected function setUp(): void
    {
        parent::setUp();
        $this->previousContainer = ApplicationContext::hasContainer() ? ApplicationContext::getContainer() : null;
    }

    protected function tearDown(): void
    {
        if (! empty($this->rawKeysToCleanup)) {
            $raw = $this->createRawRedis();
            $raw->del(...$this->rawKeysToCleanup);
            $this->rawKeysToCleanup = [];
        }

        if ($this->previousContainer !== null) {
            ApplicationContext::setContainer($this->previousContainer);
            $this->previousContainer = null;
        }

        parent::tearDown();
    }

    #[DataProvider('prefixAndScanOptionsProvider')]
    public function testClearWithNamespaceAndOptions(string $prefix, array $options): void
    {
        $this->runInCoroutine(function () use ($prefix, $options) {
            $factory = $this->createRedisFactory($options);
            $redis = $factory->get('default');
            $raw = $this->createRawRedis();

            $targetNsp = '/test_7769_chat';
            $similarNsp = '/test_7769_chat2';
            $otherNsp = '/test_7769_other';

            // Include a key whose room name repeats the prefix substring to ensure only the leading prefix is stripped.
            $targetKeys = [
                "ws:{$targetNsp}:stat",
                "ws:{$targetNsp}:fds:sid1",
                "ws:{$targetNsp}:rooms:{$prefix}room1",
            ];
            $similarNspKey = "ws:{$similarNsp}:stat";
            $otherNspKey = "ws:{$otherNsp}:stat";
            $unrelatedKey = 'test_7769_unrelated:key';
            $differentPrefixRawKey = "test_7769_foreign:ws:{$targetNsp}:stat";

            foreach (array_merge($targetKeys, [$similarNspKey, $otherNspKey, $unrelatedKey]) as $key) {
                $redis->set($key, '1');
                $this->rawKeysToCleanup[] = $prefix . $key;
            }
            $raw->set($differentPrefixRawKey, '1');
            $this->rawKeysToCleanup[] = $differentPrefixRawKey;

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput(['namespace' => $targetNsp]), new NullOutput());

            foreach ($targetKeys as $key) {
                $this->assertSame(0, $raw->exists($prefix . $key), "Expected {$prefix}{$key} to be deleted.");
            }
            $this->assertSame(1, $raw->exists($prefix . $similarNspKey), 'Similar namespace key must remain.');
            $this->assertSame(1, $raw->exists($prefix . $otherNspKey), 'Other namespace key must remain.');
            $this->assertSame(1, $raw->exists($prefix . $unrelatedKey), 'Unrelated key must remain.');
            $this->assertSame(1, $raw->exists($differentPrefixRawKey), 'Key with different prefix must remain.');
        });
    }

    public static function prefixAndScanOptionsProvider(): array
    {
        $cases = [
            'prefix without scan option' => [
                'test_7769_noprefix:',
                [Redis::OPT_PREFIX => 'test_7769_noprefix:'],
            ],
            'prefix with SCAN_RETRY' => [
                'test_7769_scanretry:',
                [Redis::OPT_PREFIX => 'test_7769_scanretry:', Redis::OPT_SCAN => Redis::SCAN_RETRY],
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
                'test_7769_scanprefix:',
                [Redis::OPT_PREFIX => 'test_7769_scanprefix:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
            $cases['prefix matching ws: with SCAN_PREFIX'] = [
                'ws:',
                [Redis::OPT_PREFIX => 'ws:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
            $cases['string config keys prefix and scan'] = [
                'test_7769_stringopt:',
                ['prefix' => 'test_7769_stringopt:', 'scan' => Redis::SCAN_PREFIX],
            ];
        }

        if (defined(Redis::class . '::SCAN_NOPREFIX')) {
            $cases['prefix with SCAN_NOPREFIX'] = [
                'test_7769_scannoprefix:',
                [Redis::OPT_PREFIX => 'test_7769_scannoprefix:', Redis::OPT_SCAN => Redis::SCAN_NOPREFIX],
            ];
        }

        return $cases;
    }

    #[DataProvider('rootNamespaceOptionsProvider')]
    public function testClearRootNamespaceDoesNotDeleteOtherNamespaces(string $prefix, array $options): void
    {
        $this->runInCoroutine(function () use ($prefix, $options) {
            $factory = $this->createRedisFactory($options);
            $redis = $factory->get('default');
            $raw = $this->createRawRedis();

            $rootKey = 'ws:/:stat';
            $chatKey = 'ws:/test_7769_chat:stat';
            $unrelatedKey = 'test_7769_root_keep:stat';

            foreach ([$rootKey, $chatKey, $unrelatedKey] as $key) {
                $redis->set($key, '1');
                $this->rawKeysToCleanup[] = $prefix . $key;
            }

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput(['namespace' => '/']), new NullOutput());

            $this->assertSame(0, $raw->exists($prefix . $rootKey), 'Root namespace key must be deleted.');
            $this->assertSame(1, $raw->exists($prefix . $chatKey), 'Other slash-prefixed namespace key must remain.');
            $this->assertSame(1, $raw->exists($prefix . $unrelatedKey), 'Unrelated key must remain.');
        });
    }

    public static function rootNamespaceOptionsProvider(): array
    {
        $cases = [
            'no prefix' => ['', []],
            'prefix without scan option' => ['test_7769_root:', [Redis::OPT_PREFIX => 'test_7769_root:']],
        ];

        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $cases['prefix with SCAN_PREFIX'] = [
                'test_7769_root_sp:',
                [Redis::OPT_PREFIX => 'test_7769_root_sp:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
            ];
        }

        return $cases;
    }

    #[DataProvider('globPrefixOptionsProvider')]
    public function testClearWithGlobMetacharacterPrefixes(string $prefix, array $options, array $preserveRawKeys): void
    {
        $this->runInCoroutine(function () use ($prefix, $options, $preserveRawKeys) {
            $factory = $this->createRedisFactory($options);
            $redis = $factory->get('default');
            $raw = $this->createRawRedis();

            $targetNsp = '/test_7769_chat';
            $targetKey = "ws:{$targetNsp}:stat";
            $redis->set($targetKey, '1');
            $this->rawKeysToCleanup[] = $prefix . $targetKey;

            foreach ($preserveRawKeys as $rawKey) {
                $raw->set($rawKey, '1');
                $this->rawKeysToCleanup[] = $rawKey;
            }

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput(['namespace' => $targetNsp]), new NullOutput());

            $this->assertSame(0, $raw->exists($prefix . $targetKey), "Expected {$prefix}{$targetKey} to be deleted.");
            foreach ($preserveRawKeys as $rawKey) {
                $this->assertSame(1, $raw->exists($rawKey), "Expected {$rawKey} to be preserved.");
            }
        });
    }

    public static function globPrefixOptionsProvider(): array
    {
        $targetNsp = '/test_7769_chat';
        $cases = [
            'bracket prefix default scan' => [
                '[test_7769_app]:',
                [Redis::OPT_PREFIX => '[test_7769_app]:'],
                [
                    "t:ws:{$targetNsp}:stat",
                    "[test_7769_app]:ws:{$targetNsp}2:stat",
                ],
            ],
            'wildcard app*: default scan' => [
                'test_7769_app*:',
                [Redis::OPT_PREFIX => 'test_7769_app*:'],
                [
                    "test_7769_app*:appX:ws:{$targetNsp}:stat",
                    "test_7769_appX:ws:{$targetNsp}:stat",
                    "test_7769_app*:ws:{$targetNsp}2:stat",
                ],
            ],
            'wildcard p*: default scan' => [
                'test_7769_p*:',
                [Redis::OPT_PREFIX => 'test_7769_p*:'],
                [
                    "test_7769_pX:ws:{$targetNsp}:stat",
                    "test_7769_p*:pX:ws:{$targetNsp}:stat",
                ],
            ],
            'question and backslash prefix default scan' => [
                'test_7769_q?\:',
                [Redis::OPT_PREFIX => 'test_7769_q?\:'],
                [
                    "test_7769_qA\\:ws:{$targetNsp}:stat",
                ],
            ],
        ];

        if (defined(Redis::class . '::SCAN_PREFIX')) {
            $cases['bracket prefix with SCAN_PREFIX'] = [
                '[test_7769_app_sp]:',
                [Redis::OPT_PREFIX => '[test_7769_app_sp]:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "t:ws:{$targetNsp}:stat",
                    "[test_7769_app_sp]:ws:{$targetNsp}2:stat",
                ],
            ];
            $cases['wildcard app*: with SCAN_PREFIX'] = [
                'test_7769_app_sp*:',
                [Redis::OPT_PREFIX => 'test_7769_app_sp*:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_app_sp*:appX:ws:{$targetNsp}:stat",
                    "test_7769_app_spX:ws:{$targetNsp}:stat",
                    "test_7769_app_sp*:ws:{$targetNsp}2:stat",
                ],
            ];
            $cases['wildcard p*: with SCAN_PREFIX'] = [
                'test_7769_p_sp*:',
                [Redis::OPT_PREFIX => 'test_7769_p_sp*:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_p_spX:ws:{$targetNsp}:stat",
                    "test_7769_p_sp*:pX:ws:{$targetNsp}:stat",
                ],
            ];
            $cases['question and backslash prefix with SCAN_PREFIX'] = [
                'test_7769_q_sp?\:',
                [Redis::OPT_PREFIX => 'test_7769_q_sp?\:', Redis::OPT_SCAN => Redis::SCAN_PREFIX],
                [
                    "test_7769_q_spA\\:ws:{$targetNsp}:stat",
                ],
            ];
        }

        return $cases;
    }

    public function testClearWithoutNamespaceArgumentRemovesAllSocketIOKeysUnderPrefix(): void
    {
        $this->runInCoroutine(function () {
            $prefix = 'test_7769_all:';
            $options = [Redis::OPT_PREFIX => $prefix];
            if (defined(Redis::class . '::SCAN_PREFIX')) {
                $options[Redis::OPT_SCAN] = Redis::SCAN_PREFIX;
            }
            $factory = $this->createRedisFactory($options);
            $redis = $factory->get('default');
            $raw = $this->createRawRedis();

            $wsKey1 = 'ws:/test_7769_a:stat';
            $wsKey2 = "ws:/test_7769_b:rooms:{$prefix}r1";
            $unrelatedKey = 'test_7769_keep:stat';
            $otherPrefixRawKey = 'test_7769_other_app:ws:/test_7769_a:stat';

            foreach ([$wsKey1, $wsKey2, $unrelatedKey] as $key) {
                $redis->set($key, '1');
                $this->rawKeysToCleanup[] = $prefix . $key;
            }
            $raw->set($otherPrefixRawKey, '1');
            $this->rawKeysToCleanup[] = $otherPrefixRawKey;

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput([]), new NullOutput());

            $this->assertSame(0, $raw->exists($prefix . $wsKey1));
            $this->assertSame(0, $raw->exists($prefix . $wsKey2));
            $this->assertSame(1, $raw->exists($prefix . $unrelatedKey));
            $this->assertSame(1, $raw->exists($otherPrefixRawKey));
        });
    }

    public function testClearWithCombinedScanRetryAndScanPrefixBitmask(): void
    {
        if (! defined(Redis::class . '::SCAN_PREFIX')) {
            $this->markTestSkipped('Redis::SCAN_PREFIX requires phpredis >= 5.3.0.');
        }

        $this->runInCoroutine(function () {
            $prefix = 'test_7769_combined:';
            $factory = $this->createRedisFactory([
                Redis::OPT_PREFIX => $prefix,
            ], 1);
            $redis = $factory->get('default');
            $redis->setOption(Redis::OPT_SCAN, Redis::SCAN_RETRY);
            $redis->setOption(Redis::OPT_SCAN, Redis::SCAN_PREFIX);

            $this->assertSame(Redis::SCAN_RETRY | Redis::SCAN_PREFIX, $redis->getOption(Redis::OPT_SCAN));

            $targetNsp = '/test_7769_bitmask';
            $key1 = "ws:{$targetNsp}:stat";
            $key2 = "ws:{$targetNsp}:rooms:{$prefix}r1";
            $redis->set($key1, '1');
            $redis->set($key2, '1');
            $this->rawKeysToCleanup[] = $prefix . $key1;
            $this->rawKeysToCleanup[] = $prefix . $key2;

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput(['namespace' => $targetNsp]), new NullOutput());

            $raw = $this->createRawRedis();
            $this->assertSame(0, $raw->exists($prefix . $key1));
            $this->assertSame(0, $raw->exists($prefix . $key2));
        });
    }

    public function testClearWhenGetOptionPrefixReturnsFalseOrNull(): void
    {
        foreach ([false, null, ''] as $optPrefixValue) {
            $redis = Mockery::mock(RedisProxy::class);
            $redis->shouldReceive('getOption')->once()->with(Redis::OPT_PREFIX)->andReturn($optPrefixValue);
            $redis->shouldNotReceive('getOption')->with(Redis::OPT_SCAN);
            $redis->shouldReceive('scan')
                ->once()
                ->with(null, 'ws:/test_7769_mock:*')
                ->andReturnUsing(function (&$iterator) {
                    $iterator = 0;
                    return ['ws:/test_7769_mock:stat'];
                });
            $redis->shouldReceive('del')->once()->with('ws:/test_7769_mock:stat')->andReturn(1);
            $redis->shouldReceive('scan')
                ->once()
                ->with(0, 'ws:/test_7769_mock:*')
                ->andReturn(false);

            $factory = Mockery::mock(RedisFactory::class);
            $factory->shouldReceive('get')->with('default')->andReturn($redis);

            $command = new RemoveRedisGarbage($factory);
            $command->run(new ArrayInput(['namespace' => '/test_7769_mock']), new NullOutput());
        }

        $this->assertTrue(true);
    }

    public function testClearFiltersUnmatchedKeysAndSkipsDelWhenBatchIsEmpty(): void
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

        $factory = Mockery::mock(RedisFactory::class);
        $factory->shouldReceive('get')->with('default')->andReturn($redis);

        $command = new RemoveRedisGarbage($factory);
        $command->run(new ArrayInput(['namespace' => '/chat']), new NullOutput());

        $this->assertTrue(true);
    }

    private function createRawRedis(): Redis
    {
        $redis = new Redis();
        $redis->connect('127.0.0.1', 6379);
        $redis->select(self::TEST_DB);
        return $redis;
    }

    private function createRedisFactory(array $options = [], int $maxConnections = 30): RedisFactory
    {
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->once()->with(ConfigInterface::class)->andReturn(new Config([
            'redis' => [
                'default' => [
                    'host' => 'localhost',
                    'auth' => null,
                    'port' => 6379,
                    'db' => self::TEST_DB,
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
        $container->shouldReceive('has')->andReturn(false);
        $container->shouldReceive('get')->with(StdoutLoggerInterface::class)->andReturn(new StdoutLogger(new Config([])));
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
