<?php

namespace Tests\Concerns;

use Illuminate\Support\Facades\DB;

/**
 * Business Central's tables, as far as this app reads and writes them, made in the local test
 * database inside the test's transaction (rolled back afterwards). Only the columns the app uses.
 * Use with DatabaseTransactions and $connectionsToTransact = ['bc240'].
 */
trait UsesBusinessCentralTables
{
    public const IMPORTED_ORDERS = 'FCL1$Imported Orders$23dc970e-11e8-4d9b-8613-b7582aec86ba';
    public const VENDOR = 'FCL1$Vendor$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const SLAUGHTER_DATA = 'FCL1$SlaughterData$23dc970e-11e8-4d9b-8613-b7582aec86ba';
    public const SALES_HEADER = 'FCL1$Sales Header$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const SALES_INVOICE_HEADER = 'FCL1$Sales Invoice Header$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const SALES_INVOICE_LINE = 'FCL1$Sales Invoice Line$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const EMPLOYEE = 'FCL1$Employee$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const IMPORTED_SALES = 'FCL1$Imported SalesAL$23dc970e-11e8-4d9b-8613-b7582aec86ba';
    public const RMK_IMPORTED_SALES = 'RMK$Imported SalesAL$23dc970e-11e8-4d9b-8613-b7582aec86ba';
    public const CUSTOMER = 'FCL1$Customer$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const CUSTOMER_EXT = 'FCL1$Customer$437dbf0e-84ff-417a-965d-ed2bb9650972$ext';
    public const SHIP_TO_ADDRESS = 'FCL1$Ship-to Address$437dbf0e-84ff-417a-965d-ed2bb9650972';
    public const WEB_PORTAL = 'Web Portal$23dc970e-11e8-4d9b-8613-b7582aec86ba';

    protected $connectionsToTransact = ['bc240'];

    protected function createBusinessCentralTables(): void
    {
        $text = fn (int $n = 50) => "nvarchar({$n}) NOT NULL DEFAULT ''";
        $salesAl = [
            'ExtDocNo' => $text(35), 'LineNo' => 'int NOT NULL', 'CustNO' => $text(20), 'Date' => 'datetime NULL', 'SPCode' => $text(20),
            'ItemNo' => $text(20), 'Qty' => 'decimal(38,20) NOT NULL DEFAULT 0', 'UnitPrice' => 'decimal(38,20) NOT NULL DEFAULT 0',
            'TotalHeaderAmount' => 'decimal(38,20) NOT NULL DEFAULT 0', 'LineAmount' => 'decimal(38,20) NOT NULL DEFAULT 0',
            'TotalHeaderQty' => 'decimal(38,20) NOT NULL DEFAULT 0', 'Type' => 'int NOT NULL DEFAULT 0', 'Executed' => 'tinyint NOT NULL DEFAULT 0',
            'Posted' => 'tinyint NOT NULL DEFAULT 0', 'ItemBlockedStatus' => 'int NOT NULL DEFAULT 0', 'RevertFlag' => 'tinyint NOT NULL DEFAULT 0',
            'CUInvoiceNo' => $text(50), 'CUNo' => $text(50), 'SigningTime' => $text(50),
        ];

        $tables = [
            self::IMPORTED_ORDERS => [
                'External Document No_' => $text(35), 'Line No_' => 'int NOT NULL', 'Sell-to Customer No_' => $text(20),
                'Shipment Date' => 'datetime NULL', 'Salesperson Code' => $text(20), 'Ship-to Code' => $text(10), 'Ship-to Name' => $text(100),
                'Item No_' => $text(20), 'Quantity' => 'decimal(38,20) NOT NULL DEFAULT 0', 'Unit of Measure' => $text(10),
                'Status' => 'int NOT NULL DEFAULT 0', 'Product Specification' => $text(250), 'Customer Specification' => $text(250),
                'Expected Line Count' => 'int NOT NULL DEFAULT 0', 'Error Message' => $text(250), 'PDA Order' => 'tinyint NOT NULL DEFAULT 0',
                'Company' => $text(30),
            ],
            self::VENDOR => ['No_' => $text(20), 'Phone No_' => $text(30), 'Contact' => $text(100), 'Name' => $text(100), 'City' => $text(30),
                'Vendor Posting Group' => $text(20), 'Blocked' => 'int NOT NULL DEFAULT 0'],
            self::SLAUGHTER_DATA => ['VendorNo' => $text(20), 'Settlement Date' => 'datetime NULL'],
            self::SALES_HEADER => ['Document Type' => 'int NOT NULL', 'No_' => $text(20), 'Posting Date' => 'datetime NULL', 'Salesperson Code' => $text(20),
                'External Document No_' => $text(35), 'Status' => 'int NOT NULL DEFAULT 0'],
            self::SALES_INVOICE_HEADER => ['No_' => $text(20), 'External Document No_' => $text(35), 'Salesperson Code' => $text(20),
                'Posting Date' => 'datetime NULL', 'Sell-to Customer No_' => $text(20), 'Sell-to Customer Name' => $text(100),
                'Ship-to Code' => $text(10), 'Ship-to Name' => $text(100), 'Shipment Date' => 'datetime NULL', 'Quote No_' => $text(20),
                'CUInvoiceNo' => $text(50), 'CUNo' => $text(50), 'SignTime' => $text(50)],
            self::SALES_INVOICE_LINE => ['Document No_' => $text(20), 'No_' => "nvarchar(20) NULL", 'Quantity' => 'decimal(38,20) NOT NULL DEFAULT 0',
                'Unit of Measure Code' => $text(10), 'Shipment Date' => 'datetime NULL'],
            self::EMPLOYEE => ['No_' => $text(20)],
            self::IMPORTED_SALES => $salesAl,
            self::RMK_IMPORTED_SALES => $salesAl + ['Location' => $text(20)],
            self::CUSTOMER => ['No_' => $text(20), 'Name' => $text(100), 'Phone No_' => $text(30)],
            self::CUSTOMER_EXT => ['No_' => $text(20), self::WEB_PORTAL => 'tinyint NOT NULL DEFAULT 0'],
            self::SHIP_TO_ADDRESS => ['Customer No_' => $text(20), 'Code' => $text(10), 'Name' => $text(100)],
        ];

        foreach ($tables as $table => $columns) {
            $sql = implode(', ', array_map(fn ($name, $type) => "[{$name}] {$type}", array_keys($columns), $columns));
            DB::connection('bc240')->statement("CREATE TABLE [{$table}] ({$sql})");
        }
    }

    protected function bc(string $table)
    {
        return DB::connection('bc240')->table($table);
    }
}
