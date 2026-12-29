<?php

namespace Tests\Feature;

use Illuminate\Foundation\Testing\DatabaseTransactions;
use Tests\Concerns\FakesExternalServices;
use Tests\Concerns\UsesBusinessCentralTables;
use Tests\TestCase;

/** Shop and feed mill till invoices into Business Central, and eTIMS signatures onto posted invoices. */
class InvoicesSyncTest extends TestCase
{
    use DatabaseTransactions, FakesExternalServices, UsesBusinessCentralTables;

    protected function setUp(): void
    {
        parent::setUp();
        $this->createBusinessCentralTables();
        $this->useFakeServices();
    }

    private function tillLine(array $overrides = []): array
    {
        return $overrides + [
            'extdocno' => 'iv-0001', 'line_no' => 1, 'cust_no' => 'C100', 'date' => '2026-12-29', 'sp_code' => 'S21',
            'item_code' => 'J31099999', 'qty' => '2.5', 'price' => '480', 'total_amt' => '1680', 'line_amount' => '1200',
            'total_qty' => '3.5', 'CuInvoiceNo' => '0040000001', 'CuNo' => 'CU-01', 'SignTime' => '2026-12-29 09:15:00',
        ];
    }

    public function test_shop_invoices_are_written_to_imported_sales_and_marked_imported()
    {
        $this->respond('/shop-invoices', [$this->tillLine(), $this->tillLine(['line_no' => 2, 'item_code' => 'J31099998', 'qty' => '1'])]);
        $this->respond('/update-imported', 'ok');

        $this->get('/api/fetch-save-invoices')->assertOk()->assertJson(['success' => true, 'action' => 'Shop Invoices synced successfully']);

        $rows = $this->bc(self::IMPORTED_SALES)->orderBy('LineNo')->get();
        $this->assertCount(2, $rows);
        $this->assertSame('IV-0001', $rows[0]->ExtDocNo); // upper case in BC
        $this->assertSame('C100', $rows[0]->CustNO);
        $this->assertSame('S21', $rows[0]->SPCode);
        $this->assertEquals(2.5, (float) $rows[0]->Qty);
        $this->assertEquals(480, (float) $rows[0]->UnitPrice);
        $this->assertEquals(1680, (float) $rows[0]->TotalHeaderAmount);
        $this->assertSame(2, (int) $rows[0]->Type);
        $this->assertSame('0040000001', $rows[0]->CUInvoiceNo);
        $this->assertSame('2026-12-29 09:15:00', $rows[0]->SigningTime);

        // the till is told which invoices went in, as it sent them
        $this->assertSame(['iv-0001', 'iv-0001'], $this->receivedJson('/update-imported'));
        $this->assertSame('POST', $this->received('/shop-invoices')[0]['method']);

        // a second run updates the lines instead of adding them
        $this->respond('/shop-invoices', [$this->tillLine(['qty' => '4'])]);
        $this->get('/api/fetch-save-invoices')->assertOk()->assertJson(['success' => true]);
        $this->assertSame(2, $this->bc(self::IMPORTED_SALES)->count());
        $this->assertEquals(4, (float) $this->bc(self::IMPORTED_SALES)->where('LineNo', 1)->value('Qty'));
    }

    public function test_shop_invoices_with_nothing_to_send()
    {
        $this->get('/api/fetch-save-invoices')->assertOk()->assertJson(['success' => true, 'message' => 'No data to insert invoices.']);
        $this->get('/api/fetch-save-invoices-feedmill')->assertOk()->assertJson(['success' => true, 'message' => 'No data to insert invoices.']);
        $this->assertSame([], $this->received('/update-imported'));
    }

    public function test_feed_mill_invoices_go_to_the_rmk_company_under_one_customer()
    {
        $this->respond('/feedmill-invoices', [$this->tillLine(['extdocno' => 'fm-0007', 'cust_no' => 'IGNORED'])]);
        $this->respond('/update-imported', 'ok');

        $this->get('/api/fetch-save-invoices-feedmill')->assertOk()->assertJson(['success' => true, 'action' => 'Feedmill Shop Invoices synced successfully']);

        $row = $this->bc(self::RMK_IMPORTED_SALES)->first();
        $this->assertSame('FM-0007', $row->ExtDocNo);
        $this->assertSame('C00600', $row->CustNO);
        $this->assertSame('STR002', $row->Location);
        $this->assertSame(0, $this->bc(self::IMPORTED_SALES)->count());
        $this->assertSame(['fm-0007'], $this->receivedJson('/update-imported'));
    }

    /**
     * On main the update fails: Laravel 9 writes `update [table] as [a] set ...`, which SQL Server
     * refuses, and the route answers with the error. The invoices asked about are the right ones.
     */
    public function test_signatures_are_asked_for_recent_unsigned_invoices_but_not_written()
    {
        $today = today()->format('Y-m-d');
        $this->bc(self::SALES_INVOICE_HEADER)->insert([
            ['No_' => 'A1', 'External Document No_' => 'IV-1', 'Posting Date' => $today, 'CUInvoiceNo' => ''],
            ['No_' => 'A2', 'External Document No_' => 'IV-2', 'Posting Date' => $today, 'CUInvoiceNo' => '0049999'],   // already signed
            ['No_' => 'A3', 'External Document No_' => 'SI-3', 'Posting Date' => $today, 'CUInvoiceNo' => ''],          // not a till invoice
            ['No_' => 'A4', 'External Document No_' => 'IV-4', 'Posting Date' => today()->subDays(5)->format('Y-m-d'), 'CUInvoiceNo' => ''], // too old
        ]);
        $this->respond('/invoice-signatures', [['External_doc_no' => 'IV-1', 'SignTime' => '2026-12-29 10:00:00', 'CuNo' => 'CU-9', 'CuInvoiceNo' => '0040000042']]);

        $response = $this->get('/api/fetch-update-invoices-signatures')->assertOk()->assertJson(['action' => 'fetchUpdateInvoicesSignatures()']);

        $this->assertSame(['IV-1'], $this->receivedJson('/invoice-signatures'));
        $this->assertStringContainsString("Incorrect syntax near the keyword 'as'", (string) $response->json('Error'));
        $this->assertSame('', $this->bc(self::SALES_INVOICE_HEADER)->where('No_', 'A1')->value('CUInvoiceNo'));
    }

    public function test_signatures_with_nothing_to_update()
    {
        $this->get('/api/fetch-update-invoices-signatures')->assertOk()->assertJson(['success' => true, 'message' => 'No data to update signatures.']);
    }
}
