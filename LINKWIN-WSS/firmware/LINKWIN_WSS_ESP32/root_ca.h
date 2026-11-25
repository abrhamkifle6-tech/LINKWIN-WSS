#pragma once
// REQUIRED: Paste the PEM-encoded trusted root CA certificate for your Render
// service's TLS certificate chain here. Obtain it after deployment using the
// OpenSSL instructions in docs/firmware-setup.md.
// Do NOT use setInsecure() for deployed radios.
static const char ROOT_CA_PEM[] PROGMEM = R"LINKWIN_CA(
PASTE_TRUSTED_ROOT_CA_PEM_HERE
)LINKWIN_CA";
