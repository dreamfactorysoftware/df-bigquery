<?php

namespace DreamFactory\Core\BigQuery\Tests;

use DreamFactory\Core\BigQuery\Database\Query\Grammars\BigQueryGrammar;
use DreamFactory\Core\BigQuery\Resources\Table;
use DreamFactory\Core\Database\Schema\ColumnSchema;
use DreamFactory\Core\Database\Schema\TableSchema;
use DreamFactory\Core\Exceptions\BadRequestException;
use Illuminate\Container\Container;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

/**
 * The order parameter names fields of the table (or aliases of selected
 * aggregates), each with an optional ASC/DESC and NULLS FIRST/LAST, and every
 * term reaches the query as a quoted identifier.
 *
 * Runs runQuery() against an in-memory SQLite table through the BigQuery query
 * grammar (SQLite accepts its backtick quoting); nothing reaches BigQuery.
 */
class OrderByTest extends TestCase
{
    /** @var SQLiteConnection */
    private $connection;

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
        $this->connection->statement('create table docs (id integer, name text, owner integer, score integer)');
        $this->connection->table('docs')->insert([
            ['id' => 1, 'name' => 'b', 'owner' => 7, 'score' => 10],
            ['id' => 2, 'name' => 'a', 'owner' => 7, 'score' => 20],
            ['id' => 3, 'name' => null, 'owner' => 8, 'score' => 30],
            ['id' => 4, 'name' => 'a', 'owner' => 8, 'score' => 40],
            ['id' => 5, 'name' => 'c', 'owner' => 8, 'score' => 50],
        ]);

        // DB::raw() for the aggregate select expressions.
        $app = new Container();
        $app->instance('db', $this->connection);
        Facade::setFacadeApplication($app);
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        parent::tearDown();
    }

    private function table(): Table
    {
        $schema = new TableSchema(['name' => 'docs', 'internalName' => 'docs']);
        foreach (['id', 'name', 'owner', 'score'] as $name) {
            $col = new ColumnSchema(['name' => $name, 'type' => 'string', 'db_type' => 'STRING']);
            $col->quotedName = '`' . $name . '`';
            if ('score' === $name) {
                $col->alias = 'points';
            }
            $schema->addColumn($col);
        }

        $table = (new ReflectionClass(OrderByTestTable::class))->newInstanceWithoutConstructor();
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
                    public function typecastToClient($value, $info)
                    {
                        return $value;
                    }
                };
            }
        };
        (new ReflectionProperty(Table::class, 'parent'))->setValue($table, $parent);

        return $table;
    }

    /** @return array{0: string, 1: array} the SELECT that ran and the returned rows */
    private function query(array $extras): array
    {
        $this->connection->flushQueryLog();
        $this->connection->enableQueryLog();
        $method = new ReflectionMethod(Table::class, 'runQuery');
        $rows = $method->invoke($this->table(), 'docs', $this->connection->table('docs'), $extras + ['limit' => 10]);
        $log = $this->connection->getQueryLog();

        return [end($log)['query'], $rows];
    }

    public static function orders(): array
    {
        return [
            'one field'          => ['name desc', 'order by `name` desc'],
            'default direction'  => ['name', 'order by `name` asc'],
            'two fields'         => ['name desc, id', 'order by `name` desc, `id` asc'],
            'documented form'    => ['owner ASC,id DESC', 'order by `owner` asc, `id` desc'],
            'extra spaces'       => ['  name   DESC ,  id  ', 'order by `name` desc, `id` asc'],
            'case'               => ['NAME Desc, ID', 'order by `name` desc, `id` asc'],
            'field alias'        => ['points desc', 'order by `score` desc'],
            'nulls last'         => ['name asc nulls last, id', 'order by `name` asc NULLS LAST, `id` asc'],
            'nulls first'        => ['name DESC NULLS FIRST', 'order by `name` desc NULLS FIRST'],
            'nulls last only'    => ['name nulls last, id', 'order by `name` asc NULLS LAST, `id` asc'],
            'nulls first only'   => ['name NULLS FIRST', 'order by `name` asc NULLS FIRST'],
            'quoted names'       => ['`name` desc, `id`', 'order by `name` desc, `id` asc'],
            'quoted alias'       => ['`points` nulls last', 'order by `score` asc NULLS LAST'],
            'unknown direction'  => ['name sideways', 'order by `name` asc'],
        ];
    }

    #[DataProvider('orders')]
    public function testOrderUsesQuotedFields(string $order, string $expected): void
    {
        [$sql] = $this->query(['order' => $order]);

        $this->assertStringContainsString($expected . ' limit', $sql);
    }

    public function testOrderSortsRows(): void
    {
        [, $rows] = $this->query(['order' => 'name desc, id desc', 'fields' => 'id']);
        $this->assertSame([5, 1, 4, 2, 3], array_map('intval', array_column($rows, 'id')));

        [, $rows] = $this->query(['order' => 'owner desc, points', 'fields' => 'id']);
        $this->assertSame([3, 4, 5, 1, 2], array_map('intval', array_column($rows, 'id')));

        [, $rows] = $this->query(['order' => '`name` nulls last, id', 'fields' => 'id']);
        $this->assertSame([2, 4, 1, 5, 3], array_map('intval', array_column($rows, 'id')));
    }

    public static function invalidOrders(): array
    {
        return [
            'unknown field'         => ['name, other desc', 'other'],
            'unknown first field'   => ['other, name', 'other'],
            'expression'            => ['name desc, LOWER(name)', 'LOWER(name)'],
            'parenthesized'         => ['(id), name', '(id)'],
            'number'                => ['name, 2', '2'],
            'trailing comma'        => ['name,', ''],
            'qualified name'        => ['docs.name, id', 'docs.name'],
            'aggregate, no group'   => ['COUNT_ALL desc, name', 'COUNT_ALL'],
            'quoted unknown'        => ['name, `other`', 'other'],
            'quoted qualified'      => ['`docs`.`name`, id', '`docs`.`name`'],
            'quoted with backtick'  => ['`na`me`', '`na`me`'],
        ];
    }

    #[DataProvider('invalidOrders')]
    public function testUnknownOrderFieldIsRejected(string $order, string $field): void
    {
        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage("Invalid field '$field' in order by clause.");
        $this->query(['order' => $order]);
    }

    public function testSemicolonIsRejected(): void
    {
        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage('Invalid order by clause in request.');
        $this->query(['order' => 'name; id']);
    }

    /** Grouped requests can order by the aliases of the aggregates they select. */
    public function testOrderByAggregateAlias(): void
    {
        [$sql, $rows] = $this->query([
            'group'  => 'owner',
            'fields' => 'owner,COUNT(*),SUM(points)',
            'order'  => 'COUNT_ALL desc, owner',
        ]);
        $this->assertStringContainsString('group by `owner` order by `COUNT_ALL` desc, `owner` asc limit', $sql);
        $this->assertSame([8, 7], array_map('intval', array_column($rows, 'owner')));

        [$sql] = $this->query(['group' => 'owner', 'fields' => 'owner,SUM(points)', 'order' => 'sum_points']);
        $this->assertStringContainsString('order by `SUM_points` asc limit', $sql);

        [$sql] = $this->query(['group' => 'owner', 'fields' => 'owner,COUNT(*)', 'order' => '`COUNT_ALL` desc']);
        $this->assertStringContainsString('order by `COUNT_ALL` desc limit', $sql);
    }

    public function testOrderByAggregateNotSelectedIsRejected(): void
    {
        $this->expectException(BadRequestException::class);
        $this->expectExceptionMessage("Invalid field 'SUM_id' in order by clause.");
        $this->query(['group' => 'owner', 'fields' => 'owner,SUM(points)', 'order' => 'SUM_id']);
    }
}

class OrderByTestTable extends Table
{
    protected function getMaxRecordsReturnedLimit()
    {
        return 1000;
    }
}
