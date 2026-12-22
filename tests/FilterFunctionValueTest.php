<?php

namespace DreamFactory\Core\BigQuery\Tests;

use DreamFactory\Core\BigQuery\Database\Query\Grammars\BigQueryGrammar;
use DreamFactory\Core\BigQuery\Resources\Table;
use DreamFactory\Core\Database\Schema\ColumnSchema;
use DreamFactory\Core\Exceptions\BadRequestException;
use Illuminate\Database\SQLiteConnection;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

/**
 * Filters that compare a column with one of the recognized no-argument BigQuery
 * functions, written bare (born < CURRENT_DATE()) or in parentheses
 * (born < (CURRENT_DATE())), alone or inside AND/OR groups, from the client or
 * from a role filter. The function stays with the value and is used as is;
 * every other value is bound as a parameter.
 *
 * Drives parseFilterString() and convertFilterToNative() directly with a stub
 * parent service and an in-memory SQLite query builder that is never executed.
 * Filter strings contain no "{", so Session::replaceLookups() needs no container.
 */
class FilterFunctionValueTest extends TestCase
{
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

    private function table(): Table
    {
        $table = (new ReflectionClass(Table::class))->newInstanceWithoutConstructor();
        $parent = new class {
            public function getSchema()
            {
                return new class {
                    public function typecastToNative($value, $info)
                    {
                        return $value;
                    }
                };
            }
        };
        (new ReflectionProperty(Table::class, 'parent'))->setValue($table, $parent);

        return $table;
    }

    /** @return ColumnSchema[] keyed by lowercase field name, as the parser expects. */
    private function fields(): array
    {
        $fields = [];
        foreach (['id', 'born', 'name'] as $name) {
            $col = new ColumnSchema(['name' => $name]);
            $col->quotedName = '`' . $name . '`';
            $fields[$name] = $col;
        }

        return $fields;
    }

    /** @return array{0: string, 1: array} emitted SQL fragment and bound values */
    private function parse(string $filter, array $inParams = []): array
    {
        $method = new ReflectionMethod(Table::class, 'parseFilterString');
        $params = [];
        $sql = $method->invokeArgs($this->table(), [$filter, &$params, $this->fields(), $inParams]);

        return [$sql, array_map('strval', $params)];
    }

    private function builder()
    {
        $connection = new SQLiteConnection(new \PDO('sqlite::memory:'));
        $connection->setQueryGrammar(new BigQueryGrammar($connection));

        return $connection->table('people');
    }

    private function convert($builder, string $clientFilter, array $ssFilters = []): void
    {
        $method = new ReflectionMethod(Table::class, 'convertFilterToNative');
        $method->invoke($this->table(), $builder, $clientFilter, [], $ssFilters, $this->fields());
    }

    public static function functionFilters(): array
    {
        return [
            'bare'                    => ['born < CURRENT_DATE()', '`born` < CURRENT_DATE()', []],
            'parenthesized value'     => ['born < (CURRENT_DATE())', '`born` < (CURRENT_DATE())', []],
            'wrapped bare'            => ['(born < CURRENT_TIMESTAMP())', '(`born` < CURRENT_TIMESTAMP())', []],
            'wrapped parenthesized'   => ['(born < (CURRENT_TIMESTAMP()))', '(`born` < (CURRENT_TIMESTAMP()))', []],
            'keyword in parentheses'  => ['born < (CURRENT_DATE)', '`born` < (CURRENT_DATE)', []],
            'lowercase'               => ['born <= current_datetime()', '`born` <= current_datetime()', []],
            'uuid'                    => ['name != GENERATE_UUID()', '`name` != GENERATE_UUID()', []],
            'and group'               => ['(born < CURRENT_DATE()) and (id > 2)', '(`born` < CURRENT_DATE()) AND (`id` > ?)', ['2']],
            'or group, function last' => ['(id = 1) or (born < (CURRENT_DATE()))', '(`id` = ?) OR (`born` < (CURRENT_DATE()))', ['1']],
            'bare and/or'             => ['born < CURRENT_DATE() AND id > 2', '(`born` < CURRENT_DATE()) AND (`id` > ?)', ['2']],
            'nested groups'           => [
                '((born < CURRENT_DATE()) and (id > 2)) or (id = 1)',
                '((`born` < CURRENT_DATE()) AND (`id` > ?)) OR (`id` = ?)',
                ['2', '1'],
            ],
            'nested, function at end' => [
                '(id = 1) or ((id > 2) and (born < (CURRENT_DATE())))',
                '(`id` = ?) OR ((`id` > ?) AND (`born` < (CURRENT_DATE())))',
                ['1', '2'],
            ],
            'not'                     => ['not (born < CURRENT_DATE())', 'NOT(`born` < CURRENT_DATE())', []],
            'value list'              => ['born in (CURRENT_DATE(), CURRENT_DATETIME())', '`born` IN (CURRENT_DATE(),CURRENT_DATETIME())', []],
        ];
    }

    #[DataProvider('functionFilters')]
    public function testFunctionValueKeepsItsParentheses(string $filter, string $expectedSql, array $expectedParams): void
    {
        [$sql, $params] = $this->parse($filter);

        $this->assertSame($expectedSql, $sql);
        $this->assertSame($expectedParams, $params);
    }

    /** Anything that is not exactly one of the recognized functions is bound. */
    public static function boundValues(): array
    {
        return [
            'quoted function name'  => ["born < 'CURRENT_DATE()'", 'CURRENT_DATE()'],
            'function with args'    => ['born < CURRENT_DATE(1)', 'CURRENT_DATE(1)'],
            'expression'            => ['born < CURRENT_DATE() + 1', 'CURRENT_DATE() + 1'],
            'parenthesized sum'     => ['id = (1 + 1)', '(1 + 1)'],
            'unlisted function'     => ['born < NOW()', 'NOW()'],
            'unlisted, parens'      => ['born < (NOW())', '(NOW())'],
            'double parentheses'    => ['born < ((CURRENT_DATE()))', '((CURRENT_DATE()))'],
            'bare keyword'          => ['born < CURRENT_DATE', 'CURRENT_DATE'],
            'plain parenthesized'   => ['name = (abc)', '(abc)'],
            'unclosed, not at end'  => ['name = (abc', '(abc)'],
            'empty call'            => ['name = abc()', 'abc()'],
        ];
    }

    #[DataProvider('boundValues')]
    public function testOtherValuesAreBound(string $filter, string $bound): void
    {
        [$sql, $params] = $this->parse($filter);

        $this->assertMatchesRegularExpression('/^`(born|id|name)` [<=]+ \?$/', $sql);
        $this->assertSame([$bound], $params);
    }

    /** Filters without functions parse as before. */
    public static function unchangedFilters(): array
    {
        return [
            ['id in (1,2,3)', '`id` IN (?,?,?)', ['1', '2', '3']],
            ["(name = 'a(b')", '(`name` = ?)', ['a(b']],
            ["(id > 1) and ((name = 'a(b'))", '(`id` > ?) AND ((`name` = ?))', ['1', 'a(b']],
            ["name like '%(x)%'", '`name` LIKE ?', ['%(x)%']],
            ['((id = 1) or (id = 2)) and (id > 0)', '((`id` = ?) OR (`id` = ?)) AND (`id` > ?)', ['1', '2', '0']],
            ['(id = 1 AND name = 2)', '((`id` = ?) AND (`name` = ?))', ['1', '2']],
        ];
    }

    #[DataProvider('unchangedFilters')]
    public function testFiltersWithoutFunctionsParseAsBefore(string $filter, string $expectedSql, array $expectedParams): void
    {
        [$sql, $params] = $this->parse($filter);

        $this->assertSame($expectedSql, $sql);
        $this->assertSame($expectedParams, $params);
    }

    /** Client and role filters stay separate groups when either uses a function. */
    public function testClientFunctionFilterWithRoleFilter(): void
    {
        $builder = $this->builder();
        $this->convert($builder, 'born < (CURRENT_DATE())', ['filters' => [['name' => 'id', 'operator' => '>', 'value' => '2']]]);

        $this->assertStringContainsString('where (`born` < (CURRENT_DATE())) and ((`id` > ?))', $builder->toSql());
        $this->assertSame(['2'], array_map('strval', $builder->getBindings()));
    }

    public function testRoleFilterWithFunctionValue(): void
    {
        $builder = $this->builder();
        $ss = ['filter_op' => 'OR', 'filters' => [
            ['name' => 'born', 'operator' => '<', 'value' => 'CURRENT_DATE()'],
            ['name' => 'id', 'operator' => '=', 'value' => '1'],
        ]];
        $this->convert($builder, 'id > 0', $ss);

        $this->assertStringContainsString('where (`id` > ?) and ((`born` < CURRENT_DATE()) OR (`id` = ?))', $builder->toSql());
        $this->assertSame(['0', '1'], array_map('strval', $builder->getBindings()));
    }

    /** A value from params is used as is only in the parenthesized form. */
    public function testParamValues(): void
    {
        $this->assertSame(['`born` > ?', ['CURRENT_DATE()']], $this->parse('born > :p', [':p' => 'CURRENT_DATE()']));
        $this->assertSame(['`born` > (CURRENT_DATE())', []], $this->parse('born > :p', [':p' => '(CURRENT_DATE())']));
        $this->assertSame(['`name` = ?', ['(abc)']], $this->parse('name = :p', [':p' => '(abc)']));
    }

    /** Unbalanced input is refused as a whole group. */
    public function testUnbalancedFunctionFilterIsRejected(): void
    {
        $filters = [
            'born < CURRENT_DATE())', '((born < CURRENT_DATE())', 'born < CURRENT_DATE()) OR (id > 0',
            'born < CURRENT_DATE(', '(born < CURRENT_DATE()', 'born < (CURRENT_DATE(', 'name = abc(',
            'name contains (', '(id > 0) and (born < CURRENT_DATE(', 'id in (1,2(',
        ];
        foreach ($filters as $filter) {
            try {
                $this->convert($this->builder(), $filter);
                $this->fail("Accepted: $filter");
            } catch (BadRequestException $e) {
                $this->assertStringContainsString('Unbalanced parentheses', $e->getMessage(), $filter);
            }
        }
    }

    public function testSplitOuterParentheses(): void
    {
        $method = new ReflectionMethod(Table::class, 'splitOuterParentheses');
        $split = fn($s) => $method->invoke(null, $s);

        $this->assertSame([null, 'id = 1', null], $split('id = 1'));
        $this->assertSame(['((', 'id = 1', ')'], $split('((id = 1)'));
        $this->assertSame([null, 'born < CURRENT_DATE(', '))'], $split('born < CURRENT_DATE())'));
        $this->assertSame(['(', 'born < (CURRENT_DATE(', ')))'], $split('(born < (CURRENT_DATE()))'));
        $this->assertSame(['(', '', ')'], $split('()'));
    }

    /** A field with a filter db function uses the function in place of its name. */
    public function testFieldWithFilterDbFunction(): void
    {
        $col = new ColumnSchema(['name' => 'name']);
        $col->quotedName = '`name`';
        $col->dbFunction = [['use' => ['FILTER'], 'function' => 'UPPER(name)']];

        $method = new ReflectionMethod(Table::class, 'parseFilterString');
        $params = [];
        $sql = $method->invokeArgs($this->table(), ["name = 'ABC'", &$params, ['name' => $col], []]);

        $this->assertSame('UPPER(name) = ?', $sql);
        $this->assertSame(['ABC'], $params);
    }

    /** An empty pair of parentheses is refused as an unparsable filter. */
    public function testEmptyParenthesesAreRefused(): void
    {
        $this->expectException(BadRequestException::class);
        $this->parse('()');
    }
}
