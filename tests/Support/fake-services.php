<?php

/**
 * Stand-in for the outside services QRCodeService calls with curl (the orders portal, fcl-orders,
 * the shop and feed mill tills, ...), run with PHP's built-in web server by FakesExternalServices.
 * Nothing here leaves this computer.
 *
 * Each request is written to requests.jsonl; the answer comes from responses.json, by full
 * address (path and query) first, then by path. Anything not set there gets an empty 404.
 */
$dir = getenv('FAKE_SERVICES_DIR');
$uri = $_SERVER['REQUEST_URI'];
$path = parse_url($uri, PHP_URL_PATH);

if ($path === '/ready') {
    echo 'ok';
    return;
}

file_put_contents($dir . '/requests.jsonl', json_encode([
    'method' => $_SERVER['REQUEST_METHOD'],
    'uri' => $uri,
    'path' => $path,
    'body' => file_get_contents('php://input'),
]) . "\n", FILE_APPEND | LOCK_EX);

$responses = is_file($dir . '/responses.json') ? json_decode(file_get_contents($dir . '/responses.json'), true) : [];
$body = $responses[$uri] ?? $responses[$path] ?? null;

if ($body === null) {
    http_response_code(404);
    return;
}

header('Content-Type: application/json');
echo $body;
