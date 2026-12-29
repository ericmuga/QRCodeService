<?php

namespace Tests\Feature;

use Illuminate\Foundation\Testing\DatabaseTransactions;
use Illuminate\Support\Facades\Route;
use Tests\Concerns\FakesExternalServices;
use Tests\Concerns\UsesBusinessCentralTables;
use Tests\TestCase;

/** Every route is known here, so an upgrade can't add or drop one unnoticed; and the ones broken on main. */
class RoutesTest extends TestCase
{
    use DatabaseTransactions, FakesExternalServices, UsesBusinessCentralTables;

    /** Each route and the test that covers it. */
    private const ROUTES = [
        'GET /' => 'PagesAndQrCodesTest',
        'GET logs' => 'PagesAndQrCodesTest',
        'POST generate' => 'PagesAndQrCodesTest',
        'GET portal/orders' => 'PagesAndQrCodesTest',
        'GET getOrders' => 'OrdersSyncTest',
        'GET vendor/list' => 'BusinessCentralListsTest',
        'GET orders/status/main' => 'OrdersSyncTest',
        'GET orders/status/sales' => 'RoutesTest (broken)',
        'GET fetch-mpesa-transactions' => 'BusinessCentralListsTest',
        'GET api/user' => 'PagesAndQrCodesTest',
        'GET api/generate/{text}' => 'PagesAndQrCodesTest',
        'GET api/fetch/orders' => 'OrdersSyncTest',
        'GET api/update/orders/main' => 'OrdersSyncTest',
        'GET api/update/orders/sales' => 'RoutesTest (broken)',
        'GET api/fetch-save-docwyn' => 'OrdersSyncTest',
        'GET api/fetch-docwyn-api' => 'OrdersSyncTest',
        'GET api/fetch/vendorList/{from?}/{to?}' => 'BusinessCentralListsTest',
        'GET api/employee-list' => 'BusinessCentralListsTest',
        'GET api/fetch-save-invoices' => 'InvoicesSyncTest',
        'GET api/fetch-save-invoices-feedmill' => 'InvoicesSyncTest',
        'GET api/fetch-save-invoices/custom' => 'RoutesTest (broken)',
        'GET api/fetch-update-invoices-signatures' => 'InvoicesSyncTest',
        'GET api/fetch-update-specific-invoices-signatures' => 'RoutesTest (broken)',
        'GET api/fetch/shipments' => 'RoutesTest (broken)',
        'GET api/fetch/shipment/lines' => 'BusinessCentralListsTest',
        'GET api/fetch/insert/portal-customers' => 'BusinessCentralListsTest',
        'GET api/fetch/insert/portal-customers-addresses' => 'BusinessCentralListsTest',
        'GET api/insert/mpesa-payments' => 'BusinessCentralListsTest',
    ];

    protected function setUp(): void
    {
        parent::setUp();
        $this->createBusinessCentralTables();
        $this->useFakeServices();
    }

    public function test_every_route_is_listed_here()
    {
        $routes = collect(Route::getRoutes()->getRoutes())
            ->reject(fn ($route) => str_starts_with($route->uri(), '_ignition') || str_starts_with($route->uri(), '_debugbar') || $route->uri() === 'sanctum/csrf-cookie')
            ->map(fn ($route) => collect($route->methods())->reject(fn ($m) => $m === 'HEAD')->implode('|') . ' ' . $route->uri())
            ->sort()->values()->all();

        $listed = collect(array_keys(self::ROUTES))->sort()->values()->all();

        $this->assertSame($listed, $routes, 'A route was added or removed: list it in RoutesTest::ROUTES with the test that covers it.');
    }

    /** These fail on main too (the controller methods were never written); the upgrade keeps them as they are. */
    public function test_routes_to_missing_controller_methods_fail()
    {
        foreach (['/orders/status/sales', '/api/update/orders/sales', '/api/fetch-save-invoices/custom', '/api/fetch-update-specific-invoices-signatures'] as $uri) {
            $this->get($uri)->assertStatus(500);
        }
    }

    /** The shipments query filters on a join that is commented out, so it fails on main too; nothing is sent. */
    public function test_shipments_route_fails_and_sends_nothing()
    {
        $this->bc(self::SALES_INVOICE_HEADER)->insert(['No_' => 'INV1', 'Shipment Date' => today()->format('Y-m-d')]);

        $this->get('/api/fetch/shipments')->assertStatus(500);

        $this->assertSame([], $this->received('/save-shipments'));
    }
}
