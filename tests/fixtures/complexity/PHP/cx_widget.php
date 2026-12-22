<?php
// Same-namespace pair: no `use`, so every copy shares namespace CxApp and
// resolves sibling classes through the shared namespace lookup.
namespace CxApp;

class CxWidget extends CxBase
{
    private CxHelper $helper;

    public function render(): string
    {
        return $this->helper->assist($this->name());
    }

    public function name(): string
    {
        return 'widget';
    }
}
