<?php

namespace Tests\Feature;

use Illuminate\Foundation\Testing\DatabaseTransactions;
use Illuminate\Http\Client\Request;
use Illuminate\Support\Facades\Http;
use Tests\Concerns\FakesExternalServices;
use Tests\Concerns\UsesBusinessCentralTables;
use Tests\TestCase;

/** Orders into Business Central (portal and DocWyn) and their statuses back to the portal. */
class OrdersSyncTest extends TestCase
{
    use DatabaseTransactions, FakesExternalServices, UsesBusinessCentralTables;

    protected function setUp(): void
    {
        parent::setUp();
        $this->createBusinessCentralTables();
        $this->useFakeServices();
    }

    private function portalOrder(array $overrides = []): array
    {
        return $overrides + [
            'tracking_no' => 'PO-042-0001', 'id' => 1, 'customer_code' => 'C001', 'shipment_date' => '2026-12-30',
            'sales_code' => '042', 'ship_to_code' => 'S01', 'ship_to_name' => 'Shop One', 'item_code' => 'J31099999',
            'quantity' => 4.5, 'unit_of_measure' => 'KG', 'product_specifications' => 'sliced', 'customer_specification' => 'none',
            'expected_line_count' => 2,
        ];
    }

    public function test_portal_orders_are_written_to_imported_orders_and_updated_on_the_next_run()
    {
        foreach (['/getOrders', '/api/fetch/orders'] as $uri) {
            $this->bc(self::IMPORTED_ORDERS)->delete();
            $this->respond('/portal-orders', [
                $this->portalOrder(),
                $this->portalOrder(['id' => 2, 'item_code' => 'J31099998', 'quantity' => 1.5, 'unit_of_measure' => 'PC']),
                $this->portalOrder(['id' => 3, 'shipment_date' => '01/08/2025']), // this one date is always left out
            ]);

            $this->get($uri)->assertOk()->assertJson(['success' => true, 'action' => 'Orders Insert']);

            $rows = $this->bc(self::IMPORTED_ORDERS)->orderBy('Line No_')->get();
            $this->assertSame([1, 2], $rows->pluck('Line No_')->map(fn ($n) => (int) $n)->all(), $uri);
            $first = $rows->first();
            $this->assertSame('PO-042-0001', $first->{'External Document No_'});
            $this->assertSame('C001', $first->{'Sell-to Customer No_'});
            $this->assertSame('2026-12-30', substr($first->{'Shipment Date'}, 0, 10));
            $this->assertSame('S01', $first->{'Ship-to Code'});
            $this->assertSame('Shop One', $first->{'Ship-to Name'});
            $this->assertEquals(4.5, (float) $first->Quantity);
            $this->assertSame('sliced', $first->{'Product Specification'});
            $this->assertSame(2, (int) $first->{'Expected Line Count'});
            $this->assertSame('FCL', $first->Company);
            $this->assertSame(0, (int) $first->Status);

            // the next run updates the same line; product specification and line count are not updated
            $this->respond('/portal-orders', [$this->portalOrder(['quantity' => 7.5, 'product_specifications' => 'whole', 'customer_specification' => 'rush', 'expected_line_count' => 9])]);
            $this->get($uri)->assertOk()->assertJson(['success' => true]);

            $line = $this->bc(self::IMPORTED_ORDERS)->where('Line No_', 1)->get();
            $this->assertCount(1, $line);
            $this->assertEquals(7.5, (float) $line[0]->Quantity);
            $this->assertSame('rush', $line[0]->{'Customer Specification'});
            $this->assertSame('sliced', $line[0]->{'Product Specification'});
            $this->assertSame(2, (int) $line[0]->{'Expected Line Count'});
        }
    }

    public function test_portal_orders_report_failure_when_the_portal_sends_nothing()
    {
        $this->get('/getOrders')->assertOk()->assertJson(['success' => false]);
        $this->assertSame(0, $this->bc(self::IMPORTED_ORDERS)->count());
    }

    public function test_order_statuses_are_sent_to_the_portal()
    {
        $today = today()->format('Y-m-d');
        $this->bc(self::SALES_HEADER)->insert([
            ['Document Type' => 1, 'Status' => 4, 'Posting Date' => $today, 'Salesperson Code' => '042', 'External Document No_' => 'PO-042-1'], // execute: 3
            ['Document Type' => 2, 'Status' => 0, 'Posting Date' => $today, 'Salesperson Code' => '042', 'External Document No_' => 'PO-042-2'], // post: 4
            ['Document Type' => 1, 'Status' => 0, 'Posting Date' => $today, 'Salesperson Code' => '042', 'External Document No_' => 'PO-042-3'], // make order: 2
            ['Document Type' => 1, 'Status' => 4, 'Posting Date' => $today, 'Salesperson Code' => '042', 'External Document No_' => 'NO-CODE'], // no -042- in it
            ['Document Type' => 1, 'Status' => 4, 'Posting Date' => today()->subDay()->format('Y-m-d'), 'Salesperson Code' => '042', 'External Document No_' => 'PO-042-9'],
        ]);
        $this->bc(self::SALES_INVOICE_HEADER)->insert(['No_' => 'INV1', 'Posting Date' => $today, 'Salesperson Code' => '042', 'External Document No_' => 'PO-042-5']);
        $this->bc(self::IMPORTED_ORDERS)->insert([
            ['External Document No_' => 'PO-042-6', 'Line No_' => 1, 'Shipment Date' => $today],
            ['External Document No_' => 'PO-042-1', 'Line No_' => 1, 'Shipment Date' => $today], // already in the sales header
        ]);
        $this->respond('/orders-status', '{"updated":true}');

        foreach (['/orders/status/main', '/api/update/orders/main'] as $uri) {
            @unlink(self::$fakeDir . '/requests.jsonl');

            $this->get($uri)->assertOk()->assertSee('{"updated":true}', false);

            $sent = collect($this->receivedJson('/orders-status'))->map(fn ($r) => $r['external_doc_no'] . '=' . $r['Status'])->sort()->values()->all();
            // the sales header rows are sent twice, as the code has always done
            $this->assertSame(['PO-042-1=3', 'PO-042-1=3', 'PO-042-2=4', 'PO-042-2=4', 'PO-042-3=2', 'PO-042-3=2', 'PO-042-5=4', 'PO-042-6=2'], $sent, $uri);
        }
    }

    /** @return array<int, array> one DocWyn order for customer 404, with every kind of line the import skips */
    private function docwynRows(): array
    {
        $line = fn (array $o) => $o + ['ext_doc_no' => 'P0123456789012345678901', 'line_no' => 10, 'item_no' => 'J31099999', 'uom_code' => 'kg',
            'quantity' => 5.6, 'cust_no' => '404', 'cust_spec' => 'cs', 'item_spec' => 'is', 'shp_code' => 'S1', 'sp_code' => '042', 'company' => 'FCL'];

        return [
            $line([]),
            $line(['quantity' => 9]),                          // same order line again: dropped
            $line(['line_no' => 20, 'item_no' => 'J31121036']), // blocked item
            $line(['line_no' => 30, 'uom_code' => 'BOX']),      // unit not KG or PC
            $line(['line_no' => 40, 'quantity' => 0.5]),       // under 1
            $line(['line_no' => 50, 'item_no' => 'J31099998', 'uom_code' => 'PC', 'quantity' => -3]), // a negative quantity is taken as positive
            ['line_no' => 60, 'item_no' => 'J31099997'],      // no order number
        ];
    }

    private function fakeDocwyn(): void
    {
        config(['app.fetch_save_docwyn_api' => 'https://docwyn.test/api/orders?key=', 'app.docwyn_api_key' => 'TESTKEY']);
        Http::fake(fn (Request $request) => Http::response(str_contains($request->url(), 'cust_no=404') ? $this->docwynRows() : []));
    }

    public function test_docwyn_orders_are_checked_and_written_to_imported_orders()
    {
        $this->fakeDocwyn();

        $this->get('/api/fetch-save-docwyn?customers[]=404')->assertOk()->assertJson(['message' => 'Data saved successfully']);

        Http::assertSent(fn (Request $r) => $r->url() === 'https://docwyn.test/api/orders?key=TESTKEY&company=FCL&recieved_date=' . today()->toDateString() . '&cust_no=404');
        Http::assertSentCount(1);

        $rows = $this->bc(self::IMPORTED_ORDERS)->orderBy('Line No_')->get();
        $this->assertSame([10, 50], $rows->pluck('Line No_')->map(fn ($n) => (int) $n)->all());
        $this->assertSame('P0123456789012345678', $rows[0]->{'External Document No_'}); // cut to 20 characters
        $this->assertEquals(5, (float) $rows[0]->Quantity);                            // whole units only
        $this->assertSame('KG', $rows[0]->{'Unit of Measure'});
        $this->assertSame(2, (int) $rows[0]->{'Expected Line Count'});
        $this->assertSame(today()->toDateString(), substr($rows[0]->{'Shipment Date'}, 0, 10));
        $this->assertSame('404', $rows[0]->{'Sell-to Customer No_'});
        $this->assertSame('042', $rows[0]->{'Salesperson Code'});
        $this->assertEquals(3, (float) $rows[1]->Quantity);
        $this->assertSame('PC', $rows[1]->{'Unit of Measure'});
    }

    public function test_docwyn_preview_shows_the_same_checks_without_writing()
    {
        $this->fakeDocwyn();

        $this->get('/api/fetch-docwyn-api?customers[]=404&received_date=2026-12-28')
            ->assertOk()
            ->assertJson([
                'action' => 'Docwyn fetch Api preview',
                'company' => 'FCL',
                'received_date' => '2026-12-28',
                'customers' => [404],
                'total_prepared_rows' => 2,
                'customer_summaries' => [[
                    'customer' => 404, 'api_rows' => 7, 'prepared_rows' => 2, 'invalid_rows' => 1, 'blocked_rows' => 1,
                    'invalid_uom_rows' => 1, 'invalid_quantity_rows' => 1, 'duplicate_rows' => 1,
                ]],
            ]);

        Http::assertSent(fn (Request $r) => str_contains($r->url(), '&recieved_date=2026-12-28&cust_no=404'));
        $this->assertSame(0, $this->bc(self::IMPORTED_ORDERS)->count());
    }

    public function test_docwyn_asks_for_every_usual_customer_when_none_is_given()
    {
        $this->fakeDocwyn();

        $this->get('/api/fetch-docwyn-api')->assertOk()->assertJson(['customers' => [404, 240, 258, 913, 914, 420, 823, 824]]);

        Http::assertSentCount(8);
    }
}
