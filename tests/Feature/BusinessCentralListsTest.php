<?php

namespace Tests\Feature;

use Illuminate\Foundation\Testing\DatabaseTransactions;
use Tests\Concerns\FakesExternalServices;
use Tests\Concerns\UsesBusinessCentralTables;
use Tests\TestCase;

/** Lists read from Business Central and sent on: pig farmers, employees, portal customers, shipments. */
class BusinessCentralListsTest extends TestCase
{
    use DatabaseTransactions, FakesExternalServices, UsesBusinessCentralTables;

    protected function setUp(): void
    {
        parent::setUp();
        $this->createBusinessCentralTables();
        $this->useFakeServices();
    }

    private function seedPigFarmers(): void
    {
        $this->bc(self::VENDOR)->insert([
            ['No_' => 'V1', 'Phone No_' => '0700000001', 'Contact' => 'Jane', 'Name' => 'Farm One', 'City' => 'Thika', 'Vendor Posting Group' => 'PIGFARMERS', 'Blocked' => 0],
            ['No_' => 'V2', 'Phone No_' => '0700000002', 'Contact' => 'Joe', 'Name' => 'Farm Two', 'City' => 'Meru', 'Vendor Posting Group' => 'PIGFARMERS', 'Blocked' => 1],
            ['No_' => 'V3', 'Phone No_' => '0700000003', 'Contact' => 'Ann', 'Name' => 'Feeds Ltd', 'City' => 'Nakuru', 'Vendor Posting Group' => 'SUPPLIERS', 'Blocked' => 0],
        ]);
        $this->bc(self::SLAUGHTER_DATA)->insert([
            ['VendorNo' => 'V1', 'Settlement Date' => today()->subDays(5)->format('Y-m-d')],
            ['VendorNo' => 'V1', 'Settlement Date' => today()->subMonths(3)->format('Y-m-d')],
            ['VendorNo' => 'V2', 'Settlement Date' => today()->subDays(5)->format('Y-m-d')],
            ['VendorNo' => 'V3', 'Settlement Date' => today()->subDays(5)->format('Y-m-d')],
        ]);
    }

    public function test_pig_farmers_settled_in_the_last_month_are_sent_on()
    {
        $this->seedPigFarmers();
        $this->respond('/save-vendors', '[true,"Saved 1 vendors"]');

        foreach (['/vendor/list', '/api/fetch/vendorList'] as $uri) {
            @unlink(self::$fakeDir . '/requests.jsonl');

            $this->get($uri)->assertOk()->assertJson(['success' => true, 'Description' => 'Saved 1 vendors', 'action' => 'Vendors List Insert']);

            $this->assertCount(1, $this->received('/save-vendors'), $uri);
        }
    }

    public function test_pig_farmers_for_a_date_range()
    {
        $this->seedPigFarmers();
        $this->respond('/save-vendors', '[true,"Saved"]');
        $from = today()->subMonths(4)->toDateString();
        $to = today()->subMonths(2)->toDateString();

        $this->get("/api/fetch/vendorList/{$from}/{$to}")->assertOk()->assertJson(['success' => true, 'Description' => 'Saved']);

        $this->assertCount(1, $this->received('/save-vendors'));
    }

    public function test_employee_numbers_are_listed()
    {
        $this->bc(self::EMPLOYEE)->insert([['No_' => 'E001'], ['No_' => 'E002']]);

        $response = $this->get('/api/employee-list')->assertOk()->assertJsonCount(2);
        $this->assertEqualsCanonicalizing(['E001', 'E002'], collect($response->json())->pluck('No_')->all());
    }

    public function test_portal_customers_and_their_addresses_are_sent_on()
    {
        $this->bc(self::CUSTOMER)->insert([
            ['No_' => 'C1', 'Name' => 'Quickmart', 'Phone No_' => '0711000001'],
            ['No_' => 'C2', 'Name' => 'Not on the portal', 'Phone No_' => '0711000002'],
            ['No_' => 'C3', 'Name' => '', 'Phone No_' => '0711000003'],
        ]);
        $this->bc(self::CUSTOMER_EXT)->insert([
            ['No_' => 'C1', self::WEB_PORTAL => 1], ['No_' => 'C2', self::WEB_PORTAL => 0], ['No_' => 'C3', self::WEB_PORTAL => 1],
        ]);
        $this->bc(self::SHIP_TO_ADDRESS)->insert([
            ['Customer No_' => 'C1', 'Code' => 'S1', 'Name' => 'Quickmart Thika'],
            ['Customer No_' => 'C1', 'Code' => 'S2', 'Name' => ''],
            ['Customer No_' => 'C2', 'Code' => 'S1', 'Name' => 'Elsewhere'],
        ]);
        $this->respond('/portal-customers', '{"inserted":1}');
        $this->respond('/portal-addresses', '{"inserted":1}');

        $this->get('/api/fetch/insert/portal-customers')->assertOk()->assertExactJson(['{"inserted":1}']);
        $this->assertSame([['customer_no' => 'C1', 'customer_name' => 'Quickmart', 'customer_phone' => '0711000001']], $this->receivedJson('/portal-customers'));

        $this->get('/api/fetch/insert/portal-customers-addresses')->assertOk();
        $this->assertSame([['customer_no' => 'C1', 'route_code' => '', 'ship_code' => 'S1', 'ship_to_name' => 'Quickmart Thika']], $this->receivedJson('/portal-addresses'));
    }

    public function test_todays_shipment_lines_are_sent_to_fcl_orders()
    {
        $today = today()->format('Y-m-d');
        $this->bc(self::SALES_INVOICE_LINE)->insert([
            ['Document No_' => 'INV1', 'No_' => 'J31099999', 'Quantity' => 2, 'Unit of Measure Code' => 'KG', 'Shipment Date' => $today],
            ['Document No_' => 'INV1', 'No_' => '41990', 'Quantity' => 1, 'Unit of Measure Code' => 'PC', 'Shipment Date' => $today], // left out
            ['Document No_' => 'INV1', 'No_' => null, 'Quantity' => 1, 'Unit of Measure Code' => 'PC', 'Shipment Date' => $today],    // left out
            ['Document No_' => 'INV2', 'No_' => 'J31099998', 'Quantity' => 1, 'Unit of Measure Code' => 'PC', 'Shipment Date' => today()->subDay()->format('Y-m-d')],
        ]);
        $this->respond('/save-shipment-lines', '"saved"');

        $this->get('/api/fetch/shipment/lines')->assertOk();

        $sent = $this->receivedJson('/save-shipment-lines');
        $this->assertCount(1, $sent);
        $this->assertSame(['shipment_no' => 'INV1', 'item_code' => 'J31099999', 'unit_measure' => 'KG'], array_diff_key($sent[0], ['quantity' => 1]));
        $this->assertEquals(2, (float) $sent[0]['quantity']);
    }

    public function test_mpesa_routes_only_answer_with_the_service_address()
    {
        // the import below the early return in insertMpesaPayments() never runs
        $this->get('/fetch-mpesa-transactions')->assertOk()->assertSee($this->fakeUrl('/mpesa-transactions'), false);
        $this->get('/api/insert/mpesa-payments')->assertOk()->assertSee($this->fakeUrl('/mpesa-transactions'), false);
        $this->assertSame([], $this->received('/mpesa-transactions'));
    }
}
