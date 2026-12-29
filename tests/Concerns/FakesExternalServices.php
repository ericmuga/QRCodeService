<?php

namespace Tests\Concerns;

use Symfony\Component\Process\Process;

/**
 * Runs tests/Support/fake-services.php and points the app's service addresses at it, so the
 * controller's own curl calls reach a stand-in that records them instead of a real service.
 */
trait FakesExternalServices
{
    private static ?Process $fakeServices = null;

    private static string $fakeHost = '';

    private static string $fakeDir = '';

    /** config key => path on the stand-in */
    private const FAKE_PATHS = [
        'portal_orders_url' => '/portal-orders',
        'update_orders_status_url' => '/orders-status',
        'save_vendors_list_api' => '/save-vendors',
        'fetch_shop_invoices_api' => '/shop-invoices',
        'fetch_feedmill_invoices_api' => '/feedmill-invoices',
        'fetch_shop_invoices_api_custom' => '/shop-invoices-custom',
        'fetch_invoices_signature_api' => '/invoice-signatures',
        'fetch_specific_invoices_signature_api' => '/specific-signatures',
        'update_imported_invoices' => '/update-imported',
        'save_shipments' => '/save-shipments',
        'save_shipments_lines' => '/save-shipment-lines',
        'insert_portal_customers_api' => '/portal-customers',
        'insert_portal_shipping_addresses_api' => '/portal-addresses',
        'fetch_mpesa_transactions_api' => '/mpesa-transactions',
    ];

    protected function useFakeServices(): void
    {
        if (!self::$fakeServices) {
            self::$fakeDir = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'qrcodeservice-fakes-' . getmypid() . '-' . substr(md5(static::class), 0, 8);
            @mkdir(self::$fakeDir, 0777, true);

            $socket = stream_socket_server('tcp://127.0.0.1:0');
            self::$fakeHost = stream_socket_get_name($socket, false);
            fclose($socket);

            self::$fakeServices = new Process(
                [PHP_BINARY, '-S', self::$fakeHost, base_path('tests/Support/fake-services.php')],
                null,
                ['FAKE_SERVICES_DIR' => self::$fakeDir]
            );
            self::$fakeServices->start();

            $deadline = microtime(true) + 15;
            while (@file_get_contents('http://' . self::$fakeHost . '/ready') !== 'ok') {
                if (microtime(true) > $deadline) {
                    throw new \RuntimeException('Fake services did not start: ' . self::$fakeServices->getErrorOutput());
                }
                usleep(50000);
            }
        }

        // a clean slate for every test
        @unlink(self::$fakeDir . '/requests.jsonl');
        @unlink(self::$fakeDir . '/responses.json');

        foreach (self::FAKE_PATHS as $key => $path) {
            config(["app.{$key}" => $this->fakeUrl($path)]);
        }
    }

    protected function fakeUrl(string $path): string
    {
        return 'http://' . self::$fakeHost . $path;
    }

    /** What the stand-in answers at this path (or path and query); arrays are sent as JSON. */
    protected function respond(string $pathOrUri, $body): void
    {
        $file = self::$fakeDir . '/responses.json';
        $responses = is_file($file) ? json_decode(file_get_contents($file), true) : [];
        $responses[$pathOrUri] = is_string($body) ? $body : json_encode($body);
        file_put_contents($file, json_encode($responses));
    }

    /** @return array<int, array{method: string, uri: string, path: string, body: string}> requests made to this path */
    protected function received(string $path): array
    {
        $file = self::$fakeDir . '/requests.jsonl';
        if (!is_file($file)) {
            return [];
        }

        $requests = array_map(fn ($line) => json_decode($line, true), array_filter(explode("\n", file_get_contents($file))));

        return array_values(array_filter($requests, fn ($r) => $r['path'] === $path));
    }

    /** The JSON body of the only request made to this path. */
    protected function receivedJson(string $path)
    {
        $requests = $this->received($path);
        $this->assertCount(1, $requests, "Expected one request to {$path}.");

        return json_decode($requests[0]['body'], true);
    }

    public static function tearDownAfterClass(): void
    {
        self::$fakeServices?->stop(0);
        self::$fakeServices = null;
        if (self::$fakeDir !== '') {
            @unlink(self::$fakeDir . '/requests.jsonl');
            @unlink(self::$fakeDir . '/responses.json');
            @rmdir(self::$fakeDir);
        }
        parent::tearDownAfterClass();
    }
}
