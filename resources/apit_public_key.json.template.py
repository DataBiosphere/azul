from azul.service.user_service import (
    UserService,
)
from azul.template import (
    emit,
)

emit(UserService().apit_public_key_for_outsourcing)
