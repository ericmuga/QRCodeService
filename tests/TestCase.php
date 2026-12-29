<?php

namespace Tests;

use Illuminate\Foundation\Testing\TestCase as BaseTestCase;
use Illuminate\Support\Facades\Http;

abstract class TestCase extends BaseTestCase
{
    use CreatesApplication {
        createApplication as bootApplication;
    }

    /** Every database connection the app has; each must be the local test database. */
    private const CONNECTIONS = ['sqlsrv', 'sales', 'bc240', 'orders', 'pickAndPack'];

    /** Addresses of outside services (config/app.php): phpunit.xml blanks them, tests point them at a stand-in. */
    public const SERVICES = ['portal_orders_url', 'update_orders_status_url', 'save_vendors_list_api', 'fetch_save_docwyn_api',
        'docwyn_api_key', 'fetch_shop_invoices_api', 'fetch_feedmill_invoices_api', 'fetch_shop_invoices_api_custom',
        'fetch_invoices_signature_api', 'fetch_specific_invoices_signature_api', 'update_imported_invoices', 'save_shipments',
        'save_shipments_lines', 'insert_portal_customers_api', 'insert_portal_shipping_addresses_api', 'fetch_mpesa_transactions_api'];

    /**
     * Checked here, before any test trait opens a connection: tests write to Business Central's
     * tables, so every connection must be the local test database, never BC or another real one.
     */
    public function createApplication()
    {
        $app = $this->bootApplication();

        foreach (self::CONNECTIONS as $name) {
            $connection = $app['config']->get("database.connections.{$name}");
            if (($connection['host'] ?? null) !== '127.0.0.1' || substr((string) ($connection['database'] ?? ''), -5) !== '-test') {
                throw new \RuntimeException("Tests must use the local '-test' database for every connection; '{$name}' is not: see phpunit.xml.");
            }
        }

        foreach (self::SERVICES as $key) {
            if ((string) $app['config']->get("app.{$key}") !== '') {
                throw new \RuntimeException("app.{$key} must be blank in tests: see phpunit.xml.");
            }
        }

        return $app;
    }

    protected function setUp(): void
    {
        parent::setUp();

        // Laravel's Http client may only reach what a test fakes (raw curl goes to the stand-in server)
        Http::preventStrayRequests();

        // a PHP or library deprecation fails the request that hits it, instead of going unseen
        $this->withoutDeprecationHandling();
    }
}
