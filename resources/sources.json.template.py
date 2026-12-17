from azul import (
    config,
)
from azul.template import (
    emit,
)

# drop! Emit no sources instead of listing them in TDR (#8559)
emit({
    'public': {catalog: [] for catalog in config.catalogs},
    'all': {catalog: [] for catalog in config.catalogs}
})
