<?php

namespace App\Support\Facades;

use Illuminate\Support\Facades\Facade;

/**
 * QrCode::format('png')->generate($text, $file), as the routes have always called it.
 *
 * @method static \App\Support\QrCode format(string $format)
 * @method static \App\Support\QrCode size(int $pixels)
 * @method static \Illuminate\Support\HtmlString|null generate(string $text, ?string $filename = null)
 *
 * @see \App\Support\QrCode
 */
class QrCode extends Facade
{
    protected static function getFacadeAccessor()
    {
        return \App\Support\QrCode::class;
    }
}
