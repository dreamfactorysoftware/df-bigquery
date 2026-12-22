<?php

namespace DreamFactory\Core\BigQuery\Tests;

use DreamFactory\Core\BigQuery\Database\Query\Grammars\BigQueryGrammar;
use DreamFactory\Core\BigQuery\Resources\Table;
use DreamFactory\Core\Database\Schema\ColumnSchema;
use DreamFactory\Core\Database\Schema\TableSchema;
use DreamFactory\Core\Enums\Verbs;
use DreamFactory\Core\Exceptions\BadRequestException;
use Illuminate\Database\SQLiteConnection;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

/**
 * The client filter and the role (server-side) filter are applied as two
 * separate nested WHERE groups, so the role filter limits every row the client
 * filter selects. Each group must have balanced parentheses. Requests by id
 * apply the role filter as its own group in the same way.
 *
 * Runs against an in-memory SQLite table through the BigQuery query grammar
 * (SQLite accepts its backtick quoting); nothing reaches BigQuery. Filter
 * strings contain no "{", so Session::replaceLookups() needs no container.
 */
class FilterGroupTest extends TestCase
{
    /** @var SQLiteConnection */
    private $connection;

    /** Role filter: owner = 7 (ids 1, 2 and 5). */
    private const OWNER_7 = ['filters' => [['name' => 'owner', 'operator' => '=', 'value' => '7']]];

    /** Role filter: (owner = 7) OR (name = 'c') (ids 1, 2, 5 and 6). */
    private const OWNER_7_OR_C = ['filter_op' => 'OR', 'filters' => [
        ['name' => 'owner', 'operator' => '=', 'value' => '7'],
        ['name' => 'name', 'operator' => '=', 'value' => "'c'"],
    ]];

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();
        if (!class_exists('Arr', false)) {
            class_alias(\Illuminate\Support\Arr::class, 'Arr');
        }
        if (!class_exists('DB', false)) {
            class_alias(\Illuminate\Support\Facades\DB::class, 'DB');
        }
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->connection = new SQLiteConnection(new \PDO('sqlite::memory:'));
        $this->connection->setQueryGrammar(new BigQueryGrammar($this->connection));
        $this->connection->statement('create table docs (id integer, name text, owner integer)');
        $this->connection->table('docs')->insert([
            ['id' => 1, 'name' => 'a', 'owner' => 7],
            ['id' => 2, 'name' => 'b', 'owner' => 7],
            ['id' => 3, 'name' => 'a', 'owner' => 8],
            ['id' => 4, 'name' => 'b', 'owner' => 8],
            ['id' => 5, 'name' => "O'Brien", 'owner' => 7],
            ['id' => 6, 'name' => 'c', 'owner' => 8],
        ]);
    }

    /** @return ColumnSchema[] keyed by lowercase field name, as the parser expects. */
    private function fields(): array
    {
        $fields = [];
        foreach (['id', 'name', 'owner'] as $name) {
            $col = new ColumnSchema(['name' => $name, 'type' => 'string', 'db_type' => 'STRING']);
            $col->quotedName = '`' . $name . '`';
            $fields[$name] = $col;
        }

        return $fields;
    }

    private function table(): Table
    {
        $schema = new TableSchema(['name' => 'docs', 'internalName' => 'docs']);
        foreach ($this->fields() as $col) {
            $schema->addColumn($col);
        }

        $table = (new ReflectionClass(FilterGroupTestTable::class))->newInstanceWithoutConstructor();
        $parent = new class($this->connection, $schema) {
            public function __construct(private $connection, private $schema)
            {
            }

            public function getConnection()
            {
                return $this->connection;
            }

            public function getTableSchema($name)
            {
                return ('docs' === strtolower($name)) ? $this->schema : null;
            }

            public function getSchema()
            {
                return new class {
                    public function typecastToNative($value, $info)
                    {
                        return $value;
                    }

                    public function typecastToClient($value, $info)
                    {
                        return $value;
                    }
                };
            }
        };
        (new ReflectionProperty(Table::class, 'parent'))->setValue($table, $parent);
        (new ReflectionProperty(Table::class, 'tableFieldsInfo'))->setValue($table, $this->fields());
        (new ReflectionProperty(Table::class, 'transactionTableSchema'))->setValue($table, $schema);
        (new ReflectionProperty(Table::class, 'transactionTable'))->setValue($table, 'docs');

        return $table;
    }

    private function builder()
    {
        return $this->connection->table('docs');
    }

    private function convert($builder, $clientFilter, ?array $ssFilters = null, array $params = []): void
    {
        $method = new ReflectionMethod(Table::class, 'convertFilterToNative');
        $method->invoke($this->table(), $builder, $clientFilter, $params, $ssFilters, $this->fields());
    }

    private function ids($builder): array
    {
        return array_map('intval', $builder->orderBy('id')->pluck('id')->all());
    }

    public function testClientAndRoleFiltersAreSeparateGroups(): void
    {
        $builder = $this->builder();
        $this->convert($builder, "name = 'a'", self::OWNER_7);

        $this->assertSame('select * from `docs` where (`name` = ?) and ((`owner` = ?))', $builder->toSql());
        $this->assertSame(['a', '7'], array_map('strval', $builder->getBindings()));
        $this->assertSame([1], $this->ids($builder));
    }

    /** An OR in the client filter stays inside its group; the role filter limits every row. */
    public function testClientOrStaysInsideItsGroup(): void
    {
        $builder = $this->builder();
        $this->convert($builder, "(name = 'a') OR (name = 'b')", self::OWNER_7);

        $this->assertSame(
            'select * from `docs` where ((`name` = ?) OR (`name` = ?)) and ((`owner` = ?))',
            $builder->toSql()
        );
        $this->assertSame([1, 2], $this->ids($builder));

        $builder = $this->builder();
        $this->convert($builder, "name = 'a' OR name = 'b'", self::OWNER_7);
        $this->assertSame([1, 2], $this->ids($builder));
    }

    /** An OR in the role filter stays inside its group as well. */
    public function testRoleOrStaysInsideItsGroup(): void
    {
        $builder = $this->builder();
        $this->convert($builder, "name = 'a'", self::OWNER_7_OR_C);

        $this->assertSame(
            'select * from `docs` where (`name` = ?) and ((`owner` = ?) OR (`name` = ?))',
            $builder->toSql()
        );
        $this->assertSame(['a', '7', 'c'], array_map('strval', $builder->getBindings()));
        $this->assertSame([1], $this->ids($builder));
    }

    public static function unbalancedFilters(): array
    {
        return [
            'closes and reopens'     => ["name = 'a') OR (name = 'b'"],
            'closes early'           => ['id > 0) OR (id > 0'],
            'extra closing'          => ["(name = 'a'))"],
            'extra opening'          => ["((name = 'a')"],
            'in single quotes'       => ["name = ') OR (id > 0) OR (name = '"],
            'in double quotes'       => ['name = "a) OR (id > 0) OR (name = b"'],
            'like in quotes'         => ["name like ') OR (id > 0) OR (name like '"],
            'from params'            => ['(name = :p) OR (id > 0'],
        ];
    }

    #[DataProvider('unbalancedFilters')]
    public function testUnbalancedClientFilterIsRejected(string $filter): void
    {
        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage('Unbalanced parentheses in filter request.');
        $this->convert($this->builder(), $filter, self::OWNER_7, [':p' => 'a']);
    }

    /** Apostrophes and parentheses inside quoted values are ordinary values. */
    public function testQuotedValuesStillWork(): void
    {
        foreach (["name = O'Brien" => "O'Brien", "name = 'x(y)'" => 'x(y)', "name = 'x)'" => 'x)', "name = '(a'" => '(a'] as $filter => $bound) {
            $builder = $this->builder();
            $this->convert($builder, $filter, self::OWNER_7);
            $this->assertSame('select * from `docs` where (`name` = ?) and ((`owner` = ?))', $builder->toSql(), $filter);
            $this->assertSame([$bound, '7'], array_map('strval', $builder->getBindings()), $filter);
        }

        $builder = $this->builder();
        $this->convert($builder, "name = O'Brien", self::OWNER_7);
        $this->assertSame([5], $this->ids($builder));
    }

    public function testRoleFilterAlone(): void
    {
        foreach (['', '  ', null, ['name' => 'a']] as $clientFilter) {
            $builder = $this->builder();
            $this->convert($builder, $clientFilter, self::OWNER_7);
            $this->assertSame('select * from `docs` where ((`owner` = ?))', $builder->toSql());
            $this->assertSame([1, 2, 5], $this->ids($builder));
        }
    }

    public function testClientFilterAlone(): void
    {
        $builder = $this->builder();
        $this->convert($builder, '(id > 1) AND (id < 4)');

        $this->assertSame('select * from `docs` where ((`id` > ?) AND (`id` < ?))', $builder->toSql());
        $this->assertSame([2, 3], $this->ids($builder));
    }

    /** Request params fill in the client filter only. */
    public function testParamsApplyToClientFilterOnly(): void
    {
        $ss = ['filters' => [['name' => 'name', 'operator' => '=', 'value' => ':p']]];
        $builder = $this->builder();
        $this->convert($builder, 'id = :p', $ss, [':p' => '1']);

        $this->assertSame('select * from `docs` where (`id` = ?) and ((`name` = ?))', $builder->toSql());
        $this->assertSame(['1', ':p'], array_map('strval', $builder->getBindings()));
    }

    public function testParenthesesBalanceCheck(): void
    {
        $method = new ReflectionMethod(Table::class, 'parenthesesAreBalanced');
        $check = fn($s) => $method->invoke(null, $s);

        $this->assertFalse($check('`id` > ?) OR (`id` > ?'));
        $this->assertFalse($check('(`id` > ?'));
        $this->assertFalse($check('`id` > ?)'));
        $this->assertFalse($check(') OR ('));

        $this->assertTrue($check('`id` = ?'));
        $this->assertTrue($check('(`id` > ?) OR (`id` = ?)'));
        $this->assertTrue($check('`id` IN (?,?,?)'));
        $this->assertTrue($check('`created` > (CURRENT_TIMESTAMP())'));
    }

    /** Updates and deletes by filter apply the client group and the role group. */
    public function testUpdateAndDeleteByFilter(): void
    {
        $extras = ['ss_filters' => self::OWNER_7, 'limit' => 10, 'fields' => 'id'];

        $this->connection->flushQueryLog();
        $this->connection->enableQueryLog();
        $out = $this->table()->updateRecordsByFilter('docs', ['name' => 'z'], 'id < 4', [], $extras);
        $this->assertSame([1, 2], array_map('intval', array_column($out, 'id')));
        $this->assertSame(
            'update `docs` set `name` = ? where (`id` < ?) and ((`owner` = ?))',
            $this->connection->getQueryLog()[0]['query']
        );
        $this->assertSame([1, 2], $this->ids($this->builder()->where('name', 'z')));

        $this->connection->flushQueryLog();
        $out = $this->table()->deleteRecordsByFilter('docs', "name = 'z'", [], $extras);
        $this->assertSame([1, 2], array_map('intval', array_column($out, 'id')));
        $log = $this->connection->getQueryLog();
        $this->assertSame('delete from `docs` where (`name` = ?) and ((`owner` = ?))', end($log)['query']);
        $this->assertSame([3, 4, 5, 6], $this->ids($this->builder()));
    }

    public static function filtersWithoutCondition(): array
    {
        return [
            'null'   => [null],
            'empty'  => [''],
            'spaces' => ['   '],
            'tab'    => ["\t"],
            'nul'    => ["\0"],
            'zero'   => ['0'],
            'array'  => [['name' => 'a']],
        ];
    }

    /**
     * Updates and deletes by filter need a condition from the request's own
     * filter, with or without a role filter.
     */
    #[DataProvider('filtersWithoutCondition')]
    public function testUpdateAndDeleteByFilterNeedACondition($filter): void
    {
        $this->connection->flushQueryLog();
        $this->connection->enableQueryLog();
        foreach ([self::OWNER_7, null] as $ssFilters) {
            $extras = ['ss_filters' => $ssFilters, 'limit' => 10, 'fields' => 'id'];
            foreach (['update', 'delete'] as $action) {
                try {
                    if ('update' === $action) {
                        $this->table()->updateRecordsByFilter('docs', ['name' => 'z'], $filter, [], $extras);
                    } else {
                        $this->table()->deleteRecordsByFilter('docs', $filter, [], $extras);
                    }
                    $this->fail("$action ran without a filter condition");
                } catch (BadRequestException $ex) {
                    $this->assertSame(
                        "Filter for $action request can not be empty; BigQuery requires a WHERE clause.",
                        $ex->getMessage()
                    );
                }
            }
        }

        $this->assertSame([], $this->connection->getQueryLog());
        $this->assertSame([1, 2, 3, 4, 5, 6], $this->ids($this->builder()));
        $this->assertSame([], $this->ids($this->builder()->where('name', 'z')));
    }

    /** Requests by id: GET, PATCH and DELETE with an OR role filter. */
    public function testRoleFilterGroupOnRequestsById(): void
    {
        $commit = function (string $verb, array $ids, array $extras = []) {
            $table = $this->table();
            (new ReflectionProperty(Table::class, 'action'))->setValue($table, $verb);
            (new ReflectionProperty(Table::class, 'batchIds'))->setValue($table, $ids);
            (new ReflectionProperty(Table::class, 'tableIdsInfo'))->setValue($table, [$this->fields()['id']]);
            $method = new ReflectionMethod(Table::class, 'commitTransaction');

            return $method->invoke($table, $extras + ['ss_filters' => self::OWNER_7_OR_C, 'limit' => 10, 'fields' => 'id']);
        };

        $this->connection->flushQueryLog();
        $this->connection->enableQueryLog();
        $out = $commit(Verbs::GET, [1, 3, 6]);
        $this->assertSame([1, 6], array_map('intval', array_column($out, 'id')));
        $this->assertStringContainsString(
            'where `id` in (?, ?, ?) and ((`owner` = ?) OR (`name` = ?))',
            $this->connection->getQueryLog()[0]['query']
        );

        $commit(Verbs::PATCH, [3, 4], ['updates' => ['name' => 'z']]);
        $this->assertSame([], $this->ids($this->builder()->where('name', 'z')));

        $commit(Verbs::PATCH, [2, 3], ['updates' => ['name' => 'z']]);
        $this->assertSame([2], $this->ids($this->builder()->where('name', 'z')));

        $commit(Verbs::DELETE, [3, 4]);
        $this->assertSame([1, 2, 3, 4, 5, 6], $this->ids($this->builder()));

        $commit(Verbs::DELETE, [2, 3]);
        $this->assertSame([1, 3, 4, 5, 6], $this->ids($this->builder()));
    }
}

class FilterGroupTestTable extends Table
{
    protected function getMaxRecordsReturnedLimit()
    {
        return 1000;
    }
}
