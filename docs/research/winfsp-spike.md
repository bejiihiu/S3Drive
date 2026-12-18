# WinFsp bridge spike: живой прототип (B1, B5, частично B2/B3/B4/B8)

Дата: 2026-12-18. Код спайка: `spikes/winfsp-bridge/` (отдельный крейт вне
корневого пакета, edition 2024, `winfsp 0.13.3+winfsp-2.1`,
`tokio 1.54.2` с фичами из `docs/research/crates.md`). Спайк — read-only
in-memory ФС с фикстурой в коде: `\HELLO.TXT`, `\DOCS\README.TXT`.

## Хост (разведка, verbatim)

- `rustup show`: default `stable-x86_64-pc-windows-gnu`
  (`rustc 1.100.0 (0ef1bc386 2026-11-09)`, host `x86_64-pc-windows-gnu`);
  тулчейны `stable-x86_64-pc-windows-msvc` и `1.100.0-x86_64-pc-windows-msvc`
  установлены, таргет `x86_64-pc-windows-msvc` для них установлен.
- MSVC: папки `C:\Program Files\Microsoft Visual Studio\{18,2022}` пустые,
  `cl.exe`/`vcvars64.bat`/`link.exe` не найдены, `vswhere` ничего не вернул.
- LLVM/libclang на хосте не было (`where clang`, `LIBCLANG_PATH` пусто).
- WinFsp на хосте не был установлен (нет `Program Files\WinFsp`, нет ключа
  `HKLM\SOFTWARE\WinFsp`, нет сервиса `WinFsp*`, нет `winfsp*.dll`).
- Диски: только `C:\` → свободна любая буква, спайк монтировался на `Z:`.
- Shell не админ (`IsInRole(Administrator) = False`), winget/choco есть.

## Сборка: что потребовалось и что упало

### Без libclang (первая попытка, gnu-таргет)

```
error: failed to run custom build command for `winfsp-sys v0.12.2+winfsp-2.1`
  --- stderr
  ...\winnt.h:1703:11: fatal error: 'x86intrin.h' file not found
  Unable to generate bindings: ClangDiagnostic(...)
EXIT=101
```

bindgen в `winfsp-sys` запускается всегда. Libclang добыт без админки:
`pip install --target <tmp> libclang` (18.1.1, `clang/native/libclang.dll`,
84 МБ). Дальше clang парсил mingw `winnt.h` и упирался в интринсики:
GCC-заголовки из winlibs clang не переваривает (`definition of builtin
function '__rdtsc'`, каскад ошибок в `xmmintrin.h`). Полный портативный
LLVM-MinGW 20261215 (clang 23) тоже не подошёл: libclang 18 не читает
builtin-заголовки clang 23 (`avx512fintrin.h: invalid conversion between
vector type '__m512i' ... and integer type 'int'`). Сработал шим из трёх
пустых заголовков (`x86intrin.h`, `emmintrin.h`, `mm_malloc.h`) через
`BINDGEN_EXTRA_CLANG_ARGS=-I<shim>`: bindgen-у нужны только декларации
WinFsp/WinNT, интринсики в них не используются как типы.

### С libclang + шимом (gnu-таргет): собралось

Build-скрипт самого спайка (ручной `winfsp_link_delayload()`, как в
README крейта) на gnu упал с
`exit code: 0xc0000135, STATUS_DLL_NOT_FOUND` — gnu не умеет delay-load,
`winfsp-x64.dll` грузится при старте процесса. DLL нашлась в пакете
крейта (`winfsp-sys-0.12.2+winfsp-2.1/winfsp/bin/winfsp-x64.dll`,
версия `2.1.25156.ddca7bd`); с её каталогом в `PATH` сборка прошла:

```
warning: winfsp-sys@0.12.2+winfsp-2.1: DELAYLOAD is not supported on *-pc-windows-gnu; winfsp-x64.dll will be loaded at process start.
warning: winfsp-bridge-spike@0.1.0: DELAYLOAD is not supported on *-pc-windows-gnu; winfsp-x64.dll will be loaded at process start.
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 2.50s
EXIT=0
```

### MSVC-таргет: заблокирован хостом

```
error: linker `link.exe` not found
  = note: program not found
note: the msvc targets depend on the msvc linker but `link.exe` was not found
note: please ensure that Visual Studio 2017 or later, or Build Tools for Visual Studio were installed with the Visual C++ option
EXIT=101
```

На этой машине нет ни линкера, ни Windows SDK (`Windows Kits\10\Lib`
пуст). Прод-сборка — MSVC в CI (`spikes/winfsp-bridge/ci/winfsp-spike.yml`).

## Запуск без рантайма

```
Error: Указано несуществующее устройство. (0xD000000E)
EXIT=1
```

`mount()` честно падает без установленного драйвера. Рантайм поставлен
winget-ом (`WinFsp.WinFsp 2.2.26323`, `Successfully installed`), ключ
`HKLM\SOFTWARE\WOW6432Node\WinFsp` → `InstallDir=C:\Program Files (x86)\WinFsp\`,
служба `WinFsp.Launcher` Running. Внимание: на машине остался этот
установленный рантайм 2.2 (он и нужен адаптеру).

## B1: крейт 2.1 против рантайма 2.2 — работает (дефолтная сборка)

Бинарник собран с бандл-библиотекой 2.1 (импортная либа из пакета крейта),
запущен с установленной `winfsp-x64.dll` версии 2.2.26323 в `PATH`
(не бандл-DLL 2.1). Монтирование, листинг, чтение, размонтирование — все
работают. Verbatim прогон selftest на 2.2:

```
[spike] mounted at Z:
[spike] dispatcher started
[selftest] listing "Z:"
[spike] bridge hop: dispatcher -> tokio worker -> reply, name=
[selftest]  HELLO.TXT dir=false len=64
[selftest]  DOCS dir=true len=0
[spike] read_async running on thread ThreadId(3), spawned via spawn_task
[spike] read/write buffer ptr=0x17780ad0000 align16=true len=64
[selftest] HELLO.TXT read 64 bytes: "hello from the winfsp bridge spike\nsecond line, still read-only\n"
[selftest] DOCS\README.TXT read 57 bytes
[selftest] write correctly denied: Неверная функция. (os error 1)
[selftest] create correctly denied: Отказано в доступе. (os error 5)
[selftest] PASS
[spike] unmounted and stopped
RUN_EXIT=0
```

Вторая половина B1 (сборка с фичей `system` против заголовков 2.2) —
**не проверена**, точная причина: дефолтная MSI-установка рантайма не
содержит dev-файлов. В `C:\Program Files (x86)\WinFsp\` только
`bin\`, `SxS\`, `License.txt` (нет `inc\`, нет `lib\`). Сборка с `system`
нашла InstallDir из реестра, но bindgen упал:

```
cargo:rustc-link-search=C:\Program Files (x86)\WinFsp\/lib
gen.h:8:10: fatal error: 'winfsp/winfsp.h' file not found
EXIT=101
```

До-установка Developer-фич прямым `msiexec /i winfsp-2.2.26323.msi /qn
ADDLOCAL=ALL` вернула `MSI_EXIT=1625` (политика блокирует прямой msiexec;
winget при этом сработал). **Вердикт B1: runtime-совместимость 2.1-крейта
на 2.2 доказан живым монтированием; `system`-сборка против 2.2 не
проверена из-за отсутствия dev-заголовков в runtime-установке.** Для
адаптера волны 3 дефолтная (бандл) сборка достаточна: рантайм в
дистрибутив фиксируется как 2.2.

## Мост к Tokio (B5): обе половины работают, block_on не нужен

Спайк реализует `AsyncFileSystemContext` на отдельном multi-thread
runtime (2 воркера, `enable_time`), хост — `new_with_options_async`:

- `spawn_task` → `handle.spawn(future)`. `read_async`/
  `read_directory_async` переопредены: `yield_now().await`, затем
  синхронное тело. Лог выше (`read_async running on thread ThreadId(3)`)
  доказывает: задача исполняется на воркере Tokio, dispatcher-поток
  сразу вернул `STATUS_PENDING`.
- Обязательные синхронные колбэки (`get_security_by_name`, `open`,
  `close`) к Tokio не привязаны напрямую. `get_security_by_name` ходит в
  runtime через ограниченный канал: `mpsc::Sender::blocking_send` +
  `oneshot::Receiver::blocking_recv`. Dispatcher-поток паркуется на
  канале ответов (событийное ожидание, не polling, не `block_on`).
  Лог `bridge hop: dispatcher -> tokio worker -> reply` доказывает, что
  ответ пришёл именно по хопу, а не локальным fallback-lookup (fallback
  в коде есть на случай мёртвого канала, но в прогоне не срабатывал).
  `open()` в спайке сознательно без хопа (статичная таблица) — обе формы
  показаны рядом.

Честные следствия для адаптера: (а) каноничный async-путь read/write/
read_directory через `spawn_task` работает как в доках; (б) синхронные
обязательные колбэки можно обслуживать канальным мостом без `block_on`,
но dispatcher-поток при этом занят на всё время S3-запроса — пул
диспетчеров нужен с запасом, а каждый запрос хранилища обязан иметь
deadline, иначе зависший запрос съедает поток пула; (в) `block_on` с
dispatcher-потока спайк не использовал и не проверял — не нужен, пока
канальный мост работает.

## B2 (share modes): принуждаются FSD

Пока том был припаркован, PowerShell открыл `Z:\HELLO.TXT` с
`FileShare.None`, затем второй раз так же:

```
first open FileShare.None: OK
second open denied: ... "The process cannot access the file 'Z:\HELLO.TXT' because it is being used by another process."
```

Несовместимый share-открытие отклоняется до реализации (сам трейтер
share не получает — только `granted_access`). Адаптеру не нужно
принуждать share-modes самому; коды ошибок при несовместимости даёт ядро.

## B3 (выравнивание буферов): образцы 16-выровнены

Спайк печатает адрес read-буфера один раз на процесс:

```
[spike] read/write buffer ptr=0x17780ad0000 align16=true len=64
[spike] read/write buffer ptr=0x2a05a7a0000 align16=true len=4096
```

Оба образца кратны 16. Это не гарантия контракта (выборка из двух
чтений), но косвенно: буферы WinFsp-I/O при страницах кратны 4096, а
малое чтение тоже село на границу 16. Адаптер не вправе полагаться на
выравнивание сильнее 8 без отдельной проверки на больших/смещённых
чтениях (offset-reads, constrained I/O).

## B4 (потоки по умолчанию и idle)

Припаркованный том (режим без selftest, `start()` без явного числа):

```
PID=18236
THREADS=23 WS_MB=11.5
CPU_DELTA_3S=0 THREADS_AFTER_IDLE=23
```

Процесс после `start()` держит 23 потока суммарно (dispatcher-пул
WinFsp + 2 воркера Tokio спайка + main и служебные), в простое CPU
не меняется (0 за 3 с — блокирующее ожидание на `FSP_FSCTL_TRANSACT`),
рабочий набор 11.5 МБ. Точное число дефолтных dispatcher-потоков не
изолировано (23 — это весь процесс); для адаптера число потоков
фиксируется явно через `start_with_threads(n)`, что и требовалось
документом-исследованием. Внешний доступ с живой шелл при этом работал
(`Get-ChildItem Z:\`, `Get-Content Z:\HELLO.TXT`), после убийства
процесса `Z:` исчезла (`Z_EXISTS_AFTER_KILL=False`).

## B8 (ручной delayload): подтверждена форма, не MSVC-эффект

`build.rs` спайка вызывает `winfsp::build::winfsp_link_delayload()`
(build-dependency `winfsp` с фичей `delayload`, как в upstream memfs).
На gnu-таргете функция только печатает предупреждение
`DELAYLOAD is not supported on *-pc-windows-gnu` (видно в логе сборки
выше) и на сборку не влияет. На MSVC эффект проверить на этом хосте
нельзя (нет линкера); `winfsp-sys/build.rs` добавляет delay-load сам,
дубль от ручного вызова безвреден по конструкции MSVC (`/DELAYLOAD`
повторно). Вывод: ручной вызов оставляем (README крейта его требует),
риск дубля не наблюдался.

## Что собирать адаптеру волны 3

- Зависимость: `winfsp = "0.13.3+winfsp-2.1"` дефолтными фичами (бандл
  импортная библиотека), **без** `system`. Рантайм в дистрибутиве —
  WinFsp 2.2 MSI (winget-совместимая установка; dev-заголовки не нужны).
- Сборка только в CI-подобном окружении: MSVC-таргет + VS Build Tools
  (линкер + SDK) + LLVM/libclang для bindgen. Рецепт:
  `spikes/winfsp-bridge/ci/winfsp-spike.yml`. На gnu-хосте без libclang
  сборка мертва на bindgen; с костылями (pip libclang + шим интринсиков)
  собирается, но это не прод-путь.
- Мост: `AsyncFileSystemContext::spawn_task` → отдельный multi-thread
  Tokio runtime с ограниченным числом воркеров; read/write/
  read_directory — async-методы трейта. Синхронные обязательные колбэки
  обслуживать канальным мостом (bounded mpsc + oneshot, dispatcher
  паркуется на ответе) либо локальным состоянием; `block_on` не
  использовать. Каждая операция к хранилищу из синхронного колбэка —
  с deadline.
- Хост запускать с явным `start_with_threads(n)` (дефолт не изолирован,
  процесс в простое держал 23 потока при нашем runtime на 2 воркера).
- NTSTATUS-коды брать из `windows` crate, не набирать hex руками
  (первый прогон спайка с ручными константами дал `os error -2147483645`
  на EOF-чтении — фикстура это поймала честно).
- Share-modes и read-only объём ядро принуждает само; write/create на
  read-only томе получают отказ до/вместо реализации (прогон: write →
  os error 1, create → os error 5).

## Не проверено этим спайком

- `system`-сборка против заголовков 2.2 (нет dev-файлов в MSI).
- MSVC-сборка целиком (нет link.exe/SDK на хосте) — только CI-рецепт.
- B6 (отмена pending IRP), B7 (уведомления без таймера), byte-range
  locks: в спайк не входили.
