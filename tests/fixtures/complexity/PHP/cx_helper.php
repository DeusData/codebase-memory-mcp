<?php
namespace CxApp;

class CxBase
{
    public function label(): string
    {
        return 'base';
    }
}

class CxHelper
{
    private CxWidget $widget;

    public function assist(string $text): string
    {
        $this->widget->label();
        return $this->widget->name() . $text;
    }
}
