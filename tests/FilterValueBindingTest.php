<?php

namespace DreamFactory\Core\BigQuery\Tests;

use DreamFactory\Core\BigQuery\Resources\Table;
use DreamFactory\Core\Database\Schema\ColumnSchema;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

/**
 * Filter values are bound as query parameters. Only a fixed set of no-argument
 * BigQuery functions (CURRENT_DATE(), CURRENT_DATETIME(), CURRENT_TIME(),
 * CURRENT_TIMESTAMP(), GENERATE_UUID()) is placed in the query text as written;
 * any other value, parenthesized or not, from the filter or from params, is bound.
 *
 * Drives parseFilterString() and parseFilterValue() directly with a stub parent
 * service; nothing reaches BigQuery. Filter strings contain no "{", so
 * Session::replaceLookups() needs no container.
 */
class FilterValueBindingTest extends TestCase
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
        // parseFilterValue() calls $this->parent->getSchema()->typecastToNative();
        // the stub returns the value unchanged.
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
        foreach (['id', 'name', 'created'] as $name) {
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

        return [$sql, $params];
    }

    /** @return array{0: string, 1: array} value as placed in the query text and bound values */
    private function value(string $value, array $inParams = []): array
    {
        $method = new ReflectionMethod(Table::class, 'parseFilterValue');
        $params = [];
        $out = $method->invokeArgs($this->table(), [$value, $this->fields()['name'], &$params, $inParams]);

        return [$out, $params];
    }

    public static function parenthesizedValues(): array
    {
        return [
            'word'              => ['name = (abc)', '(abc)'],
            'sum'               => ['id = (1 + 1)', '(1 + 1)'],
            'field name'        => ['name = (id)', '(id)'],
            'function with arg' => ['created < (CURRENT_DATE(1))', '(CURRENT_DATE(1))'],
            'not a keyword'     => ['created < (GENERATE_UUID)', '(GENERATE_UUID)'],
            'wrapped condition' => ['(name = (abc))', '(abc)'],
        ];
    }

    #[DataProvider('parenthesizedValues')]
    public function testParenthesizedValueIsBound(string $filter, string $bound): void
    {
        [$sql, $params] = $this->parse($filter);

        $this->assertMatchesRegularExpression('/^\(?`(id|name|created)` [<=]+ \?\)?$/', $sql);
        $this->assertSame([$bound], $params);
    }

    public function testParenthesizedValueFromParamsIsBound(): void
    {
        $this->assertSame(['`name` = ?', ['(abc)']], $this->parse('name = :p', [':p' => '(abc)']));
        $this->assertSame(
            ['(`name` = ?) AND (`id` = ?)', ['(abc)', '(1)']],
            $this->parse('(name = :p) AND (id = :q)', [':p' => '(abc)', ':q' => '(1)'])
        );
    }

    public static function functionValues(): array
    {
        return [
            ['CURRENT_TIMESTAMP()'],
            ['(CURRENT_TIMESTAMP())'],
            ['current_date()'],
            ['(CURRENT_DATETIME())'],
            ['CURRENT_TIME()'],
            ['GENERATE_UUID()'],
            ['(GENERATE_UUID())'],
            ['(CURRENT_DATE)'],
            ['(current_timestamp)'],
        ];
    }

    #[DataProvider('functionValues')]
    public function testRecognizedFunctionIsUsedAsIs(string $value): void
    {
        $this->assertSame([$value, []], $this->value($value));
    }

    public static function boundValues(): array
    {
        return [
            ['CURRENT_DATE'],
            ['NOW()'],
            ['(NOW())'],
            ['CURRENT_DATE(1)'],
            ['CURRENT_DATE() + 1'],
            ['((CURRENT_DATE()))'],
            ['(GENERATE_UUID)'],
            ['(abc)'],
            ['abc()'],
            ['()'],
        ];
    }

    #[DataProvider('boundValues')]
    public function testOtherValueIsBound(string $value): void
    {
        $this->assertSame(['?', [$value]], $this->value($value));
    }

    /** A value from params is used as is only in the parenthesized form. */
    public function testFunctionValueFromParams(): void
    {
        $this->assertSame(['(CURRENT_DATE())', []], $this->value(':p', [':p' => '(CURRENT_DATE())']));
        $this->assertSame(['(CURRENT_DATE)', []], $this->value(':p', [':p' => '(CURRENT_DATE)']));
        $this->assertSame(['?', ['CURRENT_DATE()']], $this->value(':p', [':p' => 'CURRENT_DATE()']));
        $this->assertSame(['?', ['abc']], $this->value(':p', [':p' => 'abc']));
        $this->assertSame(['?', [':other']], $this->value(':other', [':p' => 'abc']));
    }

    /** A recognized function is placed in the query text without surrounding whitespace. */
    public function testFunctionValueIsTrimmed(): void
    {
        $this->assertSame(['(CURRENT_DATE())', []], $this->value(':p', [':p' => "(CURRENT_DATE())\n"]));
        $this->assertSame(['(CURRENT_DATE())', []], $this->value(':p', [':p' => "\0(CURRENT_DATE())"]));
        $this->assertSame(['(CURRENT_DATE)', []], $this->value(':p', [':p' => " (CURRENT_DATE)\t"]));
        $this->assertSame(['CURRENT_TIMESTAMP()', []], $this->value("CURRENT_TIMESTAMP() \r"));
    }

    /** Quoted values lose their quotes and are bound, as before. */
    public function testQuotedValuesAreBound(): void
    {
        $this->assertSame(['?', ['(abc)']], $this->value("'(abc)'"));
        $this->assertSame(['?', ['CURRENT_DATE()']], $this->value('"CURRENT_DATE()"'));
        $this->assertSame(['`name` = ?', ["it's (x)"]], $this->parse("name = 'it's (x)'"));
    }
}
