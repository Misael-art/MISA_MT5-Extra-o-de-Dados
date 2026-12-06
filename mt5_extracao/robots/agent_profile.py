"""Perfil declarado do agente no contrato 2.

O contrato 1 permanece fechado. Um adaptador só existe depois de
``register_adapter`` neste processo: nada é instalado na importação.
Adaptador vazio é um contrato válido e não entra na campanha.
"""
_ADAPTERS = {}


def profile_dict(robot):
    manifest = getattr(robot, "manifest", None) or {}
    if manifest.get("contract") != 2:
        return None
    profile = manifest.get("profile")
    return profile if isinstance(profile, dict) else None


def declared(robot):
    return profile_dict(robot) is not None


def register_adapter(name, handler):
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Adaptador precisa de um nome.")
    if handler in (None, "", {}, []):
        raise ValueError("Adaptador vazio não fica instalado.")
    _ADAPTERS[name] = handler
    return name


def unregister_adapter(name):
    _ADAPTERS.pop(name, None)


def adapter_present(name):
    if not isinstance(name, str) or not name:
        return False
    return _ADAPTERS.get(name) not in (None, "", {}, [])


def ready(robot):
    """Perfil com ao menos uma entrada operável e adaptador instalado, de nome não vazio."""
    profile = profile_dict(robot)
    if not profile:
        return False
    entries = [key for key in (profile.get("entries") or []) if key != "linear_gradient"]
    return bool(entries) and adapter_present(profile.get("adapter") or "")


def as_operational(robot):
    """Perfil do Pilar Operacional a partir da declaração. None sem contrato 2."""
    profile = profile_dict(robot)
    if profile is None:
        return None
    from .operational_methods import (
        AVAILABLE, FIXED, UNAVAILABLE, RESEARCH, ENTRY, EXIT, FILTER, ENTRIES, EXITS, FILTERS,
        GRADIENT_RESEARCH, Method, Profile,
    )
    declared_keys = {
        ENTRY: set(profile.get("entries") or []),
        EXIT: set(profile.get("exits") or []),
        FILTER: set(profile.get("filters") or []),
    }
    methods = []
    for key, _label in ENTRIES:
        if key == "linear_gradient":
            methods.append(Method(key, ENTRY, UNAVAILABLE, GRADIENT_RESEARCH))
        elif key in declared_keys[ENTRY]:
            methods.append(Method(key, ENTRY, AVAILABLE, detail="Declarado no perfil do agente."))
        else:
            methods.append(Method(key, ENTRY, UNAVAILABLE, "Não declarado no perfil deste agente."))
    for key, _label in EXITS:
        if key in declared_keys[EXIT]:
            methods.append(Method(key, EXIT, FIXED,
                                  "Declarado no perfil; a regra não se desliga por parâmetro.",
                                  detail="Saída declarada pelo perfil do agente."))
        else:
            methods.append(Method(key, EXIT, UNAVAILABLE, "Não declarado no perfil deste agente."))
    for key, _label in FILTERS:
        if key in declared_keys[FILTER]:
            methods.append(Method(key, FILTER, AVAILABLE, detail="Filtro declarado no perfil do agente."))
        else:
            methods.append(Method(key, FILTER, UNAVAILABLE, "Não declarado no perfil deste agente."))
    research = (Method("linear_gradient", ENTRY, RESEARCH, GRADIENT_RESEARCH),)
    return Profile(robot.key, str(profile.get("engine") or ""), tuple(methods), research,
                   ("Perfil declarado no contrato 2.",))
