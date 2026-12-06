#pragma once
// Render may rotate certificates between Let's Encrypt and Google Trust Services.
// For TLS_VERIFY=1, concatenate ISRG Root X1 and GTS Root R1/R4 PEM certificates here.
static const char ROOT_CA_PEM[] PROGMEM = R"LINKWIN_CA(PASTE_ROOT_CA_PEM_HERE)LINKWIN_CA";
