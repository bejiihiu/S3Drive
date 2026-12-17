# WinFsp: актуальный API крейта `winfsp` и рантайма

Дата проверки: 2026-12-17. Документ фиксирует факты для проектирования
адаптера виртуального диска (один том, одна буква диска, поверх одного бакета
S3-совместимого хранилища). Код адаптера здесь не проектируется — только
подтверждённые сигнатуры, версии и ограничения.

## Как проверялось

Порядок источников: сначала Context7 (`/snowflakepowered/winfsp-rs`), затем
Ref, затем firecrawl, затем прямая сверка с первоисточниками. Все сигнатуры
ниже — копипаст с docs.rs для конкретной версии; пересказа по памяти нет.

- Context7 дал определение трейтов из репозитория `SnowflakePowered/winfsp-rs`.
  В сниппете Context7 методы `read_async`/`write_async` выглядели обязательными;
  docs.rs опровергает это — см. раздел про асинхронный трейт.
- Ref по двум запросам вернул `No results found`.
- firecrawl недоступен: `Insufficient credits to perform this request: it can
  use up to 2 credits and your team has 0 left, with plan credits resetting at
  2026-12-21T03:23:44.760Z`.
- Поэтому решающие факты сверены напрямую: crates.io API, docs.rs
  (`winfsp 0.13.3+winfsp-2.1`), GitHub `SnowflakePowered/winfsp-rs`,
  GitHub `winfsp/winfsp`.

## Итог одной таблицей

| Что | Точная версия | Дата / источник |
|---|---|---|
| Крейт `winfsp` | `0.13.3+winfsp-2.1` | crates.io: `"created_at":"2026-12-14T15:42:36.841712Z"`, `"newest_version":"0.13.3+winfsp-2.1"`, `"max_stable_version":"0.13.3+winfsp-2.1"` |
| Крейт `winfsp-sys` | `0.12.2+winfsp-2.1` | crates.io: `"created_at":"2026-12-14T15:41:42.16839Z"` |
| Нативный WinFsp (runtime) | `v2.2`, «WinFsp 2026», файл `winfsp-2.2.26323.msi` | GitHub Releases API: `"tag_name":"v2.2"`, `"prerelease":false`, `"published_at":"2026-11-19T11:52:35Z"` |
| Edition крейта `winfsp` | `2024` | crates.io, поле `"edition":"2024"` |
| Edition крейта `winfsp-sys` | `2021` | crates.io, поле `"edition":"2021"` |
| `rust_version` на crates.io | `null` (не заполнен) | crates.io для обеих версий выше |
| Rust в README крейта | бейдж `rust-1.87` | `![Stable rust](https://img.shields.io/badge/rust-1.87-blue.svg)` в корневом README репозитория |

Локальное окружение проверки: `rustc 1.100.0 (0ef1bc386 2026-11-09)`,
`cargo 1.100.0 (3acc79c0c 2026-11-05)`. Крейт с edition 2024 на этом тулчейне
совместим по конструкции; минимальный тулчейн адаптера обязан быть не ниже
бейджа `rust-1.87` из README, потому что поле `rust_version` в метаданных
крейта пусто и формального MSRV крейт не публикует.

Важное расхождение версий, которое нельзя замалчивать: последняя стабильная
версия крейта привязана к заголовкам и импортным библиотекам WinFsp **2.1**
(суффикс `+winfsp-2.1`), а последний стабильный нативный runtime — **2.2**.
Совместимость собранного против 2.1 крейта с установленным runtime 2.2, а так-
же сборка с фичей `system` против заголовков 2.2, в проверенных источниках
прямо не заявлена. Это блокер B1 (см. конец документа), а не подтверждённый факт.

Beta/preview в этом исследовании не используются: и крейт `0.13.3+winfsp-2.1`,
и нативный `v2.2` — стабильные релизы.

## Лицензии и установка нативного WinFsp

- Крейт `winfsp 0.13.3+winfsp-2.1`: crates.io `"license":"LGPL-3.0-only"`,
  Cargo.toml репозитория: `license = "LGPL-3.0-only"`. Предыдущий релиз
  `0.13.2+winfsp-2.1` имел `"license":"GPL-3.0"` — лицензия сменилась между
  релизами, продуктовое решение о допустимости LGPL фиксируется отдельным
  решением, до него распространение не планировать.
- Нативный WinFsp: GPLv3 с исключением для FLOSS. `License.txt` дословно:
  «Permission to link with a platform specific version of the WinFsp DLL
  (one of: winfsp-a64.dll, winfsp-x64.dll, winfsp-x86.dll, winfsp-msil.dll)» —
  при условиях: ПО распространяется по лицензии, удовлетворяющей Free Software
  Definition 1.141 / Open Source Definition 1.9; в UI и пользовательской
  документации есть notice «WinFsp - Windows File System Proxy, Copyright (C)
  Bill Zissimopoulos» со ссылкой на репозиторий; нет связки с проприетарным ПО.
  Коммерческая лицензия предлагается автором отдельно.
- Поддерживаемые ОС/архитектуры (README нативного проекта, дословно):
  «Supports Windows 7 to Windows 11 and the x86, x64 and ARM64 architectures».
  Проект позиционируется как Windows 10/11; Windows 7 в скоуп не берётся.
- Установка: MSI-установщик из релизов GitHub, при установке выбрать опцию
  «Developer» (заголовки и библиотеки). Для сборки крейта это не обязательно —
  см. раздел про сборку.
- Состав: ядро — драйвер режима ядра (FSD) и user-mode DLL; пользовательская
  файловая система работает без собственных kernel-компонентов.

## Фичи крейта и сборка

Cargo.toml `winfsp 0.13.3+winfsp-2.1` (verbatim):

```toml
[features]
default = ["full", "handle-util"]
debug = []
system = ["windows/Win32_System_Registry", "winfsp-sys/system"]
notify = []
build = []
delayload = ["build"]
docsrs = ["winfsp-sys/docsrs"]
handle-util = []
async-io = []
full = ["notify", "delayload", "async-io"]
windows-61 = []
windows-56 = [ "dep:windows-56" ]
windows-60 = [ "dep:windows-60" ]
windows-62 = [ "dep:windows-62" ]
```

Зависимости `winfsp 0.13.3+winfsp-2.1` для `cfg(windows)` (crates.io API):
`winfsp-sys ^0.12.2`, `windows ^0.61.1` (фичи `Win32_Foundation`,
`Win32_System_LibraryLoader`, `Win32_Security`, `Win32_Storage_FileSystem`,
`Win32_System_WindowsProgramming`, `Win32_System_Console`,
`Win32_System_Threading`, `Win32_System_ProcessStatus`, `Wdk_Foundation`),
`widestring ^1`, `thiserror ^2`, `pastey ^0.2`, `static_assertions ^1.1`,
`bytemuck ^1.13`, `parking_lot ^0.12.4`.

Дальше — проверенные факты сборки:

- По умолчанию (без фичи `system`) `winfsp-sys` собирается против включённой
  в пакет импортной библиотеки: `build.rs` для не-`system` собирает путь
  `winfsp/lib`, инклуд `winfsp/inc`, библиотеку по архитектуре
  (`winfsp-x64` / `winfsp-x86` / `winfsp-a64`). README крейта дословно:
  «By default, winfsp-rs builds against an included import library. To build
  against the installed WinFSP libraries, enable the `system` feature.»
- С фичей `system` путь установки читается из реестра
  (`SOFTWARE\WOW6432Node\WinFsp` и `SOFTWARE\WinFsp`, ключ `InstallDir`);
  без установленного WinFsp сборка с `system` упадёт с
  `WinFsp installation directory not found.` — это текст из `build.rs`.
- Для docs.rs есть фича `docsrs`: `build.rs` выводит
  `cargo:warning=WinFSP does not build on any operating system but Windows. This feature is meant for docs.rs only. It will not link when compiled into a binary.`
  и возвращает пустой `bindings.rs`. Это механизм «собрать документацию без
  линковки», а не способ собрать исполняемый файл без Windows.
- Bindgen выполняется при сборке (`bindgen = "0.72.0"` в build-dependencies
  `winfsp-sys`), то есть в CI нужен libclang/Clang для генерации биндингов.
- Delay-load: README крейта требует добавить `winfsp` в build-dependencies и
  вызвать `winfsp::build::winfsp_link_delayload()` в `build.rs` («This is
  required for winfsp-rs»). Эта функция для MSVC печатает
  `cargo:rustc-link-lib=dylib=delayimp` и
  `cargo:rustc-link-arg=/DELAYLOAD:<dll>`, для `*-pc-windows-gnullvm` —
  `-Wl,--delayload=<dll>`, для `*-pc-windows-gnu` — только предупреждение, что
  DLL загрузится при старте процесса. Пример `filesystems/memfs-winfsp-rs/build.rs`
  дословно: `fn main() { winfsp::build::winfsp_link_delayload(); }`.
  Одновременно `winfsp-sys/build.rs` сам добавляет delay-load аргументы при
  линковке — дублирование/необходимость ручного вызова на версии 0.13.3 нужно
  подтвердить экспериментальной сборкой следующего этапа (блокер B8).
- CI в самом репозитории `winfsp-rs` (`.github/workflows/build.yml`): раннер
  `windows-latest`, шаг `choco install winfsp`, сборка
  `cargo build --profile ${{ matrix.profile }} -p winfsp --verbose --features=full`.
  Имя шага тулчейна там — «Install nightly Rust» (`dtolnay/rust-toolchain@nightly`);
  для нашего проекта тулчейн фиксируется отдельно (см. про rust-1.87 выше),
  ночной тулчейн из upstream-CI в прод не копируется без отдельного обоснования.
- Итог для CI: сборка на Windows без установленного нативного WinFsp возможна
  только по умолчанию (бандл-библиотека, без `system`) и только там, где есть
  Clang/libclang для bindgen и Windows-таргет. Запуск и монтирование требуют
  установленный runtime: драйвер и служба WinFsp ставит MSI.

## Синхронный трейт `FileSystemContext`

Источник: docs.rs, `winfsp 0.13.3+winfsp-2.1`,
`winfsp/filesystem/trait.FileSystemContext.html`. Трейт доступен «only» на
Windows. Обязателен только ассоциированный тип и три метода; всё остальное —
provided-методы с дефолтной реализацией.

Дословно из описания трейта:

> If an implementor of this trait panics in any of the methods, the caller will
> receive `STATUS_NONCONTINUABLE_EXCEPTION` (0xC0000025).
>
> Any non-implemented optional methods will return
> `STATUS_INVALID_DEVICE_REQUEST` (0xC0000010).

Обязательные члены:

```rust
pub trait FileSystemContext: Sized {
    type FileContext: Sized;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> Result<FileSecurity>;
    fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: FILE_ACCESS_RIGHTS,
        file_info: &mut OpenFileInfo,
    ) -> Result<Self::FileContext>;
    fn close(&self, context: Self::FileContext);
}
```

Методы, нужные адаптеру одного тома (все — provided, сигнатуры дословно с docs.rs):

```rust
fn create(
    &self,
    file_name: &U16CStr,
    create_options: u32,
    granted_access: FILE_ACCESS_RIGHTS,
    file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
    security_descriptor: Option<&[c_void]>,
    allocation_size: u64,
    extra_buffer: Option<&[u8]>,
    extra_buffer_is_reparse_point: bool,
    file_info: &mut OpenFileInfo,
) -> Result<Self::FileContext>

fn cleanup(
    &self,
    context: &Self::FileContext,
    file_name: Option<&U16CStr>,
    flags: u32,
)

fn flush(
    &self,
    context: Option<&Self::FileContext>,
    file_info: &mut FileInfo,
) -> Result<()>

fn get_file_info(
    &self,
    context: &Self::FileContext,
    file_info: &mut FileInfo,
) -> Result<()>

fn get_security(
    &self,
    context: &Self::FileContext,
    security_descriptor: Option<&mut [c_void]>,
) -> Result<u64>

fn set_security(
    &self,
    context: &Self::FileContext,
    security_information: u32,
    modification_descriptor: ModificationDescriptor,
) -> Result<()>

fn overwrite(
    &self,
    context: &Self::FileContext,
    file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
    replace_file_attributes: bool,
    allocation_size: u64,
    extra_buffer: Option<&[u8]>,
    file_info: &mut FileInfo,
) -> Result<()>

fn read_directory(
    &self,
    context: &Self::FileContext,
    pattern: Option<&U16CStr>,
    marker: DirMarker<'_>,
    buffer: &mut [u8],
) -> Result<u32>

fn rename(
    &self,
    context: &Self::FileContext,
    file_name: &U16CStr,
    new_file_name: &U16CStr,
    replace_if_exists: bool,
) -> Result<()>

fn set_basic_info(
    &self,
    context: &Self::FileContext,
    file_attributes: u32,
    creation_time: u64,
    last_access_time: u64,
    last_write_time: u64,
    last_change_time: u64,
    file_info: &mut FileInfo,
) -> Result<()>

fn set_delete(
    &self,
    context: &Self::FileContext,
    file_name: &U16CStr,
    delete_file: bool,
) -> Result<()>

fn set_file_size(
    &self,
    context: &Self::FileContext,
    new_size: u64,
    set_allocation_size: bool,
    file_info: &mut FileInfo,
) -> Result<()>

fn read(
    &self,
    context: &Self::FileContext,
    buffer: &mut [u8],
    offset: u64,
) -> Result<u32>

fn write(
    &self,
    context: &Self::FileContext,
    buffer: &[u8],
    offset: u64,
    write_to_eof: bool,
    constrained_io: bool,
    file_info: &mut FileInfo,
) -> Result<u32>

fn get_dir_info_by_name(
    &self,
    context: &Self::FileContext,
    file_name: &U16CStr,
    out_dir_info: &mut DirInfo,
) -> Result<()>

fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> Result<()>

fn set_volume_label(
    &self,
    volume_label: &U16CStr,
    volume_info: &mut VolumeInfo,
) -> Result<()>

fn get_stream_info(
    &self,
    context: &Self::FileContext,
    buffer: &mut [u8],
) -> Result<u32>
```

Остальные provided-методы трейта в версии 0.13.3 (полный список с docs.rs):
`get_reparse_point_by_name`, `get_reparse_point`, `set_reparse_point`,
`delete_reparse_point`, `get_extended_attributes`, `set_extended_attributes`,
`control`, `dispatcher_stopped`, `with_operation_response`,
`with_operation_request`. Сигнатуры reparse/EA/control дословно:

```rust
fn get_reparse_point_by_name(
    &self, file_name: &U16CStr, is_directory: bool, buffer: &mut [u8],
) -> Result<u64>
fn get_reparse_point(
    &self, context: &Self::FileContext, file_name: &U16CStr, buffer: &mut [u8],
) -> Result<u64>
fn set_reparse_point(
    &self, context: &Self::FileContext, file_name: &U16CStr, buffer: &[u8],
) -> Result<()>
fn delete_reparse_point(
    &self, context: &Self::FileContext, file_name: &U16CStr, buffer: &[u8],
) -> Result<()>
fn get_extended_attributes(
    &self, context: &Self::FileContext, buffer: &mut [u8],
) -> Result<u32>
fn set_extended_attributes(
    &self, context: &Self::FileContext, buffer: &[u8], file_info: &mut FileInfo,
) -> Result<()>
fn control(
    &self, context: &Self::FileContext, control_code: u32, input: &[u8], output: &mut [u8],
) -> Result<u32>
fn dispatcher_stopped(&self, normally: bool)
```

Важные поправки к исходным предположениям о именах методов — в трейта версии
0.13.3 **нет** методов `set_file_info`, `delete` и
`enumerate_directory_entries`. Реальное отображение:

- «set file info» распадается на `set_basic_info` (атрибуты и времена),
  `set_file_size` (размер/аллокация) и отдельные `set_security`,
  `set_extended_attributes`, `set_delete`.
- «delete» — это `set_delete` плюс `cleanup`: документация `set_delete`
  дословно: «The file should **never** be deleted in this function. Instead,
  set a flag to indicate that the file is to be deleted later by
  [`FileSystemContext::cleanup`]».
- «enumerate directory entries» — это `read_directory` / `read_directory_async`
  с `DirMarker` и буфером, заполняемым через механизмы `DirBuffer`.

`Result<T>` в трейтах — это `winfsp::Result<T>`, алиас
`pub type Result<T> = Result<T, FspError>;` (docs.rs).

## Асинхронный трейт `AsyncFileSystemContext`

Источник: docs.rs той же версии. Трейт доступен только с фичей `async-io`
(она входит в `full` и в `default`). Дословно из описания:

> The filesystem host must be created with
> [`FileSystemHost::new_async`] or [`FileSystemHost::new_with_options_async`],
> otherwise the synchronous implementations will be used.
>
> `AsyncFileSystemContext` is executor agnostic. Futures produced by
> `read_async`, `write_async`, and `read_directory_async` will be passed to
> `AsyncFileSystemContext::spawn_task`, which is responsible for dispatching
> the task to the executor of the implementor’s choice. It is recommended,
> but not required, that the task executes on a separate thread, executing on
> the same thread may cause deadlocks.

Сигнатура целиком с docs.rs:

```rust
pub trait AsyncFileSystemContext:
    FileSystemContext
    + 'static
    + Syncwhere
    <Self as FileSystemContext>::FileContext: Sync,{
    // Required method
    fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static);

    // Provided methods
    fn read_async(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> impl Future<Output = Result<u32>> + Send { ... }
    fn write_async(
        &self,
        context: &Self::FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> impl Future<Output = Result<u32>> + Send { ... }
    fn read_directory_async(
        &self,
        context: &Self::FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> impl Future<Output = Result<u32>> + Send { ... }
    unsafe fn with_operation_response_async<T, F>(&self, f: F) -> Option<T>
       where F: FnOnce(&mut FSP_FSCTL_TRANSACT_RSP) -> T { ... }
    unsafe fn with_operation_request_async<T, F>(&self, f: F) -> Option<T>
       where F: FnOnce(&FSP_FSCTL_TRANSACT_REQ) -> T { ... }
}
```

Ключевые следствия, подтверждённые документами и кодом:

- Единственный обязательный метод — `spawn_task`. `read_async`,
  `write_async`, `read_directory_async` — provided и по умолчанию просто
  вызывают синхронные `read`/`write`/`read_directory`.
- Асинхронными могут быть только три операции: read, write, read_directory.
  Это совпадает с нативным контрактом: в `winfsp.h` у `FspFileSystemSendResponse`
  перечислены ровно «Read», «Write», «ReadDirectory» и сказано, что эти
  операции разрешено завершать позже через `STATUS_PENDING` +
  `FspFileSystemSendResponse`. Все остальные операции (`create`, `open`,
  `get_security_by_name`, `rename`, `set_delete` и т.д.) остаются синхронными
  колбэками на dispatcher-потоках.
- Паника в любом методе трейта даёт вызывающей стороне
  `STATUS_NONCONTINUABLE_EXCEPTION` (0xC0000025); нереализованные optional-
  методы возвращают `STATUS_INVALID_DEVICE_REQUEST` (0xC0000010).

## Типы информации о файле и томе

### `FileInfo` (docs.rs, дословно)

```rust
#[repr(C)]pub struct FileInfo {
    pub file_attributes: u32,
    pub reparse_tag: u32,
    pub allocation_size: u64,
    pub file_size: u64,
    pub creation_time: u64,
    pub last_access_time: u64,
    pub last_write_time: u64,
    pub change_time: u64,
    pub index_number: u64,
    pub hard_links: u32,
    pub ea_size: u32,
}
```

Поля `creation_time`/`last_access_time`/`last_write_time`/`change_time` —
FILETIME (`u64`). Существенно для адаптера: `hard_links` — дословно из docs.rs:
«The number of hard links to the file. This is unimplemented in WinFSP and
should always be 0.»

### `OpenFileInfo` (docs.rs)

Публичных полей нет: `pub struct OpenFileInfo { /* private fields */ }`.
Информация читается/пишется через `AsRef<FileInfo>`/`AsMut<FileInfo>`
(`file_info.as_mut()` в `open`/`create`). Отдельно — нормализованное имя:

```rust
pub fn set_normalized_name(&mut self, name: &[u16], prefix: Option<u16>)
pub fn normalized_name_size(&self) -> u16
```

`set_normalized_name` по документу нужен для файловых систем с сохранением
регистра; для case-sensitive систем вызов игнорируется WinFsp.

### `VolumeInfo` (docs.rs, дословно)

```rust
pub struct VolumeInfo {
    pub total_size: u64,
    pub free_size: u64,
    /* private fields */
}
```

Методов у `VolumeInfo` один — установка метки:

```rust
pub fn set_volume_label<P: AsRef<OsStr>>(&mut self, volume_label: P) -> &mut Self
```

Документация: «A `VolumeInfo` can only hold up to 32 characters. A label longer
than 32 characters will be truncated.» Как возвращаются объёмы: `total_size` и
`free_size` — публичные поля `u64` в байтах; реализация `get_volume_info`
заполняет их напрямую, например (Context7, исходник репозитория):

```rust
fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
    out_volume_info.total_size = self.total_size;
    out_volume_info.free_size = self.free_size;
    out_volume_info.set_volume_label("MY VOLUME");
    Ok(())
}
```

Для одного тома значения берутся из настроек/квоты этого тома (один бакет),
без какой-либо агрегации нескольких хранилищ: `total_size` — заявленный размер
тома, `free_size` — свободное место по учёту адаптера. Никакого серверного
запроса размера бакета API не требует и не делает за реализацию.

### `FileSecurity` (docs.rs, дословно)

```rust
pub struct FileSecurity {
    pub reparse: bool,
    pub sz_security_descriptor: u64,
    pub attributes: u32,
}
```

`get_security_by_name` — обязательный метод, даже если ACL не поддерживаются:
описание с docs.rs оговаривает, что файловым системам без ACL не нужно его
реализовывать по смыслу, но метод всё равно должен присутствовать в impl
(трейт требует его; Context7 фиксирует возврат
`FileSecurity { reparse: false, sz_security_descriptor: 0, attributes }` для
такого случая). Дескриптор пишется в переданный буфер до возврата.

## Хост: монтирование, запуск, остановка

Источник: docs.rs, `winfsp/host/struct.FileSystemHost.html`.

```rust
pub struct FileSystemHost<T: FileSystemContext, S: OperationGuardStrategy = FineGuard> { /* private fields */ }

pub fn new(volume_params: VolumeParams, context: T)
    -> Result<Self>
pub fn new_with_options(options: FileSystemParams, context: T)
    -> Result<Self>
pub fn new_async(volume_params: VolumeParams, context: T)
    -> Result<Self>   // только с фичей `async-io`
pub fn new_with_options_async(options: FileSystemParams, context: T)
    -> Result<Self>   // только с фичей `async-io`
pub fn mount<M>(&mut self, mount: M) -> Result<()>
    where for<'b> [&'b M]: Into<MountPoint<'b>>
pub fn unmount(&mut self)
pub fn stop(&mut self)
pub fn start(&mut self) -> Result<()>
pub fn start_with_threads(&mut self, num_threads: u32) -> Result<()>
```

Здесь `Result` у `FileSystemHost` — `windows_result::Result`, не
`winfsp::Result`. Дословно из описаний:

- Устройство хоста: «The user-mode filesystem host that manages the lifetime
  of the mounted filesystem.» и «A `FileSystemHost` should start within the
  context of a service.» Жизненный цикл службы отделяет `FileSystemService`.
- `mount`: «Mount the filesystem to the given mount point.» Пример с docs.rs:

```rust
host.mount("X:")?;
host.mount("../MyFileSystem".to_string())?;
host.mount(&std::path::PathBuf::from("C:/WinFspFileSystem"))?;
host.mount(MountPoint::NextFreeDrive)?;
```

- `unmount`: «Unmount the filesystem. It is safe to call this function even if
  the file system is not mounted.»
- `start_with_threads`: запуск dispatcher-цикла с заданным числом потоков.
- Стратегия блокировок выбирается типом `S` (по умолчанию `FineGuard`):
  - `FineGuard`: «WinFSP invokes filesystem callbacks from multiple
    kernel-managed dispatcher threads concurrently through shared references,
    so both `T` and `T::FileContext` must be `Sync`» (дословно из `start`).
  - `CoarseGuard`: «WinFSP serialises all callbacks behind an exclusive lock,
    so `T` and `T::FileContext` only need to be `Send` — never two threads
    inside a callback at once, equivalent to wrapping the whole filesystem
    in a `Mutex`» (дословно из `start`).
- Референсный `memfs` использует именно
  `FileSystemHost::<MemFsContext, FineGuard>::new_with_options_async(...)`.

Нативный уровень под хостом: `FspFileSystemStartDispatcher(FileSystem, ThreadCount)`
— дословно: «A value of 0 will create a default number of threads and should be
chosen in most cases.» Числовое значение дефолта в проверенных заголовках не
указано (блокер B4 — измерить рантайм-подсчётом потоков).

### `dispatcher_stopped`

Колбэк трейта сообщает, что dispatcher остановлен: «If the dispatcher was
stopped via the driver being unloaded, or otherwise some non-normal situation,
`normally` will be false.» Запрет из документации дословно: не вызывать
`FspFileSystemStopServiceIfNecessary` внутри колбэка — драйвер вызовет это
после возврата.

## Параметры тома (`VolumeParams`)

Источник: docs.rs, `winfsp/host/struct.VolumeParams.html`. Все сеттеры имеют
форму `pub fn <name>(&mut self, n: <ty>) -> &mut Self`. Значимые для одного
тома параметры, дословно по типам и описаниям с docs.rs:

- Геометрия: `sectors_per_allocation_unit(u16)`, `sector_size(u16)`,
  `max_component_length(u16)`, `volume_creation_time(u64)`,
  `volume_serial_number(u32)`.
- Очередь IRP: `irp_timeout(u32)` — «Supports a a range of 1 minute (60000) to
  10 minutes (600000)»; `irp_capacity(u32)` — «Supports from 100 packets to
  1000 packets.»
- Кэширование информации: `file_info_timeout(u32)` — «Setting this to
  `u32::MAX` enables the WinFSP cache manager»; отдельно
  `dir_info_timeout`, `volume_info_timeout`, `security_timeout`,
  `stream_info_timeout`, `extended_attribute_timeout` (каждый переопределяет
  `file_info_timeout` для своего класса запросов).
- Поведение очистки: `post_cleanup_when_modified_only(bool)` — «Set whether or
  not to post Cleanup when a file was modified/deleted»;
  `flush_and_purge_on_cleanup(bool)` — «Set whether or not to ask the OS to
  close files as soon as possible»;
  `post_disposition_only_when_necessary(bool)`.
- Имена и поиск: `case_sensitive_search(bool)`, `case_preserved_names(bool)`,
  `unicode_on_disk(bool)`, `pass_query_directory_pattern(bool)`,
  `pass_query_directory_filename(bool)` (без него `get_dir_info_by_name` не
  вызывается), `directory_marker_as_next_offset(bool)`.
- Возможности ФС: `persistent_acls(bool)`, `reparse_points(bool)`,
  `named_streams(bool)` — «Set if the file system file system supports named
  streams», `extended_attributes(bool)`, `read_only_volume(bool)`,
  `device_control(bool)`, `supports_posix_unlink_rename(bool)`,
  `wsl_features(bool)`, `allow_open_in_kernel_mode(bool)`.
- Префикс и имя: `prefix(P: AsRef<OsStr>)`, `filesystem_name(P: AsRef<OsStr>)`.
- `fsext_control_code(u32)`: «This **must** be set to 0 for user-mode drivers,
  and non-zero for kernel-mode drivers.» Там же: winfsp-rs официально не
  поддерживает kernel-mode файловые системы.

## Ошибки и маппинг в NTSTATUS

Источник: docs.rs, `winfsp/enum.FspError.html`, дословно:

```rust
#[non_exhaustive]pub enum FspError {
    HRESULT(i32),
    WIN32(u32),
    NTSTATUS(i32),
    IO(ErrorKind),
}
```

> WinFSP wraps errors from the [`windows`] crate and can coerces errors into
> the proper NTSTATUS where necessary.

Метод: `pub fn to_ntstatus(&self) -> NTSTATUS`. Для `IO(ErrorKind)` документация
предупреждает дословно: «Only a few, limited IO errors are supported.
Unsupported IO errors will panic when transformed into an NTSTATUS value.»
Следствие для адаптера: ошибки хранилища нельзя механически оборачивать в
`FspError::IO` с произвольным `ErrorKind` — нужен явный маппинг доменных
ошибок в конкретные NTSTATUS-варианты (`FspError::NTSTATUS(...)`), иначе
неподдерживаемый `ErrorKind` уронит колбэк в панику, а паника превратится в
`STATUS_NONCONTINUABLE_EXCEPTION` у вызывающего приложения.

Реализованные `From` для `FspError` (docs.rs): `From<Error>` (io),
`From<windows_result::Error>`, `From<HRESULT>`, `From<NTSTATUS>`,
`From<WIN32_ERROR>`.

## Модель потоков и мост к Tokio

### Как WinFsp поставляет запросы

Нативный дизайн (WinFsp Design, дословно по смыслу с цитатами ниже): FSD
ставит IRP в очередь `Pending`; user-mode файловая система имеет пул потоков,
каждый поток блокируется на специальном `DeviceIoControl` с кодом
`FSP_FSCTL_TRANSACT`, доставая следующий IRP из очереди. Дословно:
«The user mode file system has a thread pool where each thread attempts to get
the next IRP from the _Pending_ queue by executing a special
DeviceIoControl (+FSP_FSCTL_TRANSACT+). This DeviceIoControl blocks the user
mode file system thread». Очередь состоит из `Pending` (новые IRP), таблицы
`Process` (IRP после изъятия, ключ — указатель IRP, завершение в любом порядке)
и `Retried` (редкий повтор завершения). Синхронные операции выполняются в этих
dispatcher-потоках; асинхронные read/write/read_directory возвращают
`STATUS_PENDING` и завершаются позже вызовом `FspFileSystemSendResponse`.

### Что говорит документация крейта про отдельный поток

Единственное прямое указание docs.rs по этой теме — процитированный выше абзац
про `spawn_task`: задача должна исполняться на отдельном потоке, потому что
исполнение на том же потоков «may cause deadlocks». Внутри одного dispatcher-
потока синхронно ждать завершение собственной же задачи нельзя: поток занят
доставкой future или заблокируется, пока задача не сможет исполниться.

### Референсные реализации

Обе референсные файловые системы репозитория — `memfs` (in-memory) и `ntptfs`
(NT passthrough) — используют один и тот же паттерн: отдельный multi-thread
runtime Tokio, задача отправляется через `spawn`, вызовов `block_on` и
`spawn_blocking` в `memfs.rs` поиском не найдено.

`memfs` (`filesystems/memfs-winfsp-rs/src/memfs.rs`), дословно:

```rust
/// Multi-threaded tokio runtime used to back
/// [`AsyncFileSystemContext::spawn_task`] when slow I/O is enabled. `None`
/// when slow I/O is disabled — in that case the host is constructed
/// through the synchronous path and the async vtable is never used.
executor: Option<tokio::runtime::Runtime>,
```

```rust
let executor = if spawn_executor {
    Some(
        tokio::runtime::Builder::new_multi_thread()
            .enable_time()
            .build()
            .map_err(|e| anyhow::anyhow!("failed to build tokio runtime: {e}"))?,
    )
} else {
    None
};
```

```rust
fn spawn_task(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
    if let Some(rt) = self.executor.as_ref() {
        let _ = rt.spawn(future);
    }
}
```

```rust
async fn read_async(
    &self,
    context: &Self::FileContext,
    buffer: &mut [u8],
    offset: u64,
) -> winfsp::Result<u32> {
    self.snooze().await;
    FileSystemContext::read(self, context, buffer, offset)
}
```

Выбор хоста в `memfs` условный (комментарий дословно): «When slow I/O is enabled
we route read/write/read_directory through the async vtable so the framework
returns STATUS_PENDING to the FSD and finishes the I/O after the tokio sleep
resolves. Without slow I/O we stick to the cheaper synchronous path.» —
`FileSystemHost::<MemFsContext, FineGuard>::new_with_options_async(fs_params, context)?`
либо `::new_with_options(fs_params, context)?`.

`ntptfs` (`filesystems/ntptfs-winfsp-rs/src/fs/context.rs`), дословно:

```rust
fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static) {
    let _ = self.executor.spawn(future);
}
```

Зависимости примеров: memfs — `tokio = { version = "1", features =
["rt-multi-thread", "time"] }`; ntptfs — `tokio = { version = "1.32.0", features
= ["rt", "rt-multi-thread"] }`. Точная версия Tokio для адаптера фиксируется
на этапе проектирования каркаса отдельной проверкой; в этом документе версия
Tokio не рекомендуется.

### Что из этого следует для адаптера (подтверждено / не подтверждено)

Подтверждено:

- Каноничный мост для read/write/read_directory: `spawn_task` → `rt.spawn(future)`
  на отдельном multi-thread runtime. Dispatcher-поток при этом сразу возвращает
  `STATUS_PENDING`, задача завершает IRP позже через фреймворк.
- Фреймворк сам снимает снимок (snapshot) запроса до `spawn`: TLS-context
  операции живёт только на dispatcher-потоке. Комментарий в исходнике
  `winfsp/src/host/interface_async.rs` дословно: «WinFSP's own
  Request/Response buffers are reused across IRPs by the dispatcher loop
  (`winfsp/src/dll/fs.c:284`), so retaining their pointers across an `await`
  is unsound; an owned snapshot is.» Вывод для адаптера: нельзя удерживать
  ссылки на буферы запроса/ответа через `.await` в своём коде вне механизмов
  `with_operation_request_async`/`with_operation_response_async`.

Не подтверждено (требует проверки на следующем этапе, блокеры B5–B6):

- Синхронные операции (`create`/`open`/`get_security_by_name`/`rename`/
  `set_delete`/`get_volume_info` и др.) нельзя сделать асинхронными через
  `AsyncFileSystemContext`. Как в них ходить в S3 — из референсов не следует:
  memfs держит состояние локально в `Mutex<MemFsState>`, ntptfs ходит в NT I/O
  (его модуль `async_io.rs` — cancellation-safe обёртки overlapped I/O, которые
  переносят heap-состояние в threadpool-wait при drop future; это внутренний код
  примера, не публичный API).
- Вариант «Handle::block_on с dispatcher-потока» в референсных реализациях не
  найден. Допустимость, поведение при уже существующем runtime-контексте и
  дедлоки такого моста документацией не описаны — это предмет отдельного
  прототипа следующего этапа.
- Вариант «current_thread runtime на dispatcher-потоке» прямо противоречит
  предупреждению docs.rs про дедлок на том же потоке.

## Отмена I/O и завершение монтирования

Подтверждено по исходникам `winfsp/src/host/interface_async.rs` (версия master
репозитория, по состоянию на проверку):

- Асинхронные колбэки возвращают `STATUS_PENDING` и запускают future, которая
  обязана вызвать `FspFileSystemSendResponse`. Дословно:
  «If that future is cancelled by the executor or panics before reaching the
  send site, the IRP would stay pending forever — leaking the kernel buffer
  mapping and (worse) hanging the volume.»
- Гарантия «exactly once» реализована типом `IrpCompletion`: при drop
  незавершённой задачи (cancel executor'ом или panic-unwind) его `Drop`
  дословно «Complete the IRP with `STATUS_CANCELLED` so the kernel can release
  the request/response buffer mapping instead of leaving it pending
  indefinitely» и вызывает `FspFileSystemSendResponse` один раз.
- Остановка хоста: `FileSystemHost::drop` сначала гасит notify-timer, затем
  вызывает `begin_drain_and_wait` у `InFlightBarrier` — атомарно запрещает новые
  задачи и паркуется на `Condvar` (parking_lot), пока счётчик живых задач не
  упадёт до нуля. Это ожидание события, не polling.
- `unmount()` безопасно вызывать, даже если ФС не смонтирована (docs.rs).

Не подтверждено: отмена IRP со стороны ядра (например, закрытие хэндла во время
висящего read). В трейтах нет cancel-колбэка; как FSD ведёт себя с pending-IRP
при закрытии файла и нужен ли адаптеру собственный таймаут вокруг операций
хранилища — проверяется только экспериментом следующего этапа (блокер B6).

## Семантика Windows: что отдано WinFsp, что делает адаптер

### Совместимость с NTFS (документ `NTFS-Compatibility.asciidoc` нативного проекта)

Поддерживается WinFsp (дословно список): «Query and set volume information»,
«Open, create, close, delete files and directories», «Query and set file and
directory information», «Query and set security information (ACL's)», «Read and
write files», «Memory mapped I/O», «Directory change notifications»,
«Lock and unlock files», «Opportunistic locks», «Open, create, close, delete,
query named streams», «Reparse points with special support for symbolic links»,
«Extended attributes», «Traditional Windows and POSIX semantics for delete and
rename».

Не поддерживается (дословно): «Hard links», «Short file names», «Paging files»,
«Object ID's» (`FILE_OPEN_BY_FILE_ID`), чтение/запись тома как устройства,
«Sparse files. A user mode file system is free to implement sparse files.
However WinFsp does not support any sparse file related FSCTL or information
class codes.», «Compressed files», «Encrypted files» (аналогично sparse),
«Quotas», «The Change Journal», «Defragmentation support».

Несовместимости из того же документа: нет case-sensitive lookup на
case-insensitive ФС (`SL_CASE_SENSITIVE`); размер файла в каталоге NTFS
обновляет при cleanup — WinFsp-ФС так не делают; «WinFsp does not support
renaming a stream»; нет перечисления всех reparse point'ов через
`$Extend\$Reparse:$R:$INDEX_ALLOCATION`.

### Share modes и блокировки

- В safe-трейтах `open`/`create` параметр share-access отсутствует — передаётся
  только `granted_access: FILE_ACCESS_RIGHTS`. В сыром запросе
  (`fsctl.h`, `FSP_FSCTL_TRANSACT_REQ`) поле есть:
  `UINT32 ShareAccess; /* FILE_SHARE_{READ,WRITE,DELETE} */`.
- Репозиторий крейта приводит тест-лист ntptfs, где `create_share_test` и
  `stream_create_share_test` проходят (README репозитория, раздел Testing).
  Где именно происходит принуждение share-режима (FSD до колбэка или код
  файловых систем) из проверенных источников не следует — это блокер B2,
  проверяется поведенческим тестом следующего этапа (открытие того же файла с
  несовместимым share mode и фиксация кода ошибки у приложения).
- Отдельных lock/oplock методов в `FileSystemContext` нет; список
  поддерживаемых возможностей относит lock/unlock и oplocks к WinFsp в целом.
  Механизм принуждения байт-ранговых блокировок в проверенных документах не
  расписан — также проверяется тестом следующего этапа, а не предположением.

### Delete-pending

- Удаление выполняется парой `set_delete` → `cleanup`, при этом в `set_delete`
  файл никогда не удаляется (дословно предупреждение из docs.rs выше).
- Флаги cleanup нативного API (`winfsp.h`, enum без префикса):

```c
FspCleanupDelete                    = 0x01,
FspCleanupSetAllocationSize         = 0x02,
FspCleanupSetArchiveBit             = 0x10,
FspCleanupSetLastAccessTime         = 0x20,
FspCleanupSetLastWriteTime          = 0x40,
FspCleanupSetChangeTime             = 0x80,
```

- Нативный документ API описывает `CanDelete` дословно: «This function should
  **NEVER** delete the file or directory in question. Deletion should happen
  during Cleanup with the FspCleanupDelete flag set.» и уточняет: «It does not
  get called when a file or directory is opened with FILE_DELETE_ON_CLOSE.»
  «If both CanDelete and SetDelete are defined, SetDelete takes precedence.»
- Параметры тома `post_cleanup_when_modified_only`,
  `flush_and_purge_on_cleanup`, `post_disposition_only_when_necessary`
  управляют тем, когда cleanup вообще постится ядром; значения для адаптера
  одного тома фиксируются на этапе проектирования и покрываются
  совместимостным тестом (delete открытого файла, затем закрытие всех хэндлов).

### ADS / named streams, sparse, hard links — решения для одного тома

- ADS: включаются параметром `named_streams(bool)`; информация о потоках
  отдаётся через `get_stream_info`. Переименование потока WinFsp не поддерживает
  (см. несовместимости выше). Если параметр выключен, поведение для имён вида
  `file:stream` адаптер обязан определить и протестировать сам.
- Sparse: FSCTL и info-классы sparse WinFsp не поддерживает и дальше в
  пользовательскую ФС не пробрасывает. «Дырки» данных как модель внутри
  адаптера не запрещены, но ожидать sparse-FSCTL от приложений нельзя.
- Hard links: не поддерживаются; `FileInfo.hard_links` всегда давать `0`
  (требование docs.rs выше). Попытки создания жёсткой ссылки приложение получит
  отказом от FSD/ядра — точный код ошибки фиксируется тестом следующего этапа.

### Reparse points и расширенные атрибуты

- Reparse: параметр `reparse_points(bool)`; методы трейта
  `get_reparse_point_by_name`/`get_reparse_point`/`set_reparse_point`/
  `delete_reparse_point`; в `get_security_by_name` резолвер пробрасывается
  обёрткой автоматически — docs.rs: «winfsp-rs automatically handles resolution
  of reparse points if this method is implemented properly.»
- EA: параметр `extended_attributes(bool)`, поле `FileInfo.ea_size`, методы
  `get_extended_attributes`/`set_extended_attributes`, таймаут
  `extended_attribute_timeout`.

### Выравнивание

- Подтверждено для размеров: документ нативного API дословно: «Allocation size
  must always be aligned to the allocation unit boundary. The allocation unit
  is the product `(UINT64)SectorSize * (UINT64)SectorsPerAllocationUnit`...
  The FSD will always send properly aligned allocation sizes when setting the
  allocation size.» Обратное направление — адаптер сам округляет
  `allocation_size` вверх до `sector_size * sectors_per_allocation_unit` и
  держит инвариант `allocation_size >= file_size`.
- Не подтверждено: гарантии выравнивания указателей read/write буферов
  (`&mut [u8]`/`&[u8]` в трейтах). В проверенных исходниках крейта и нативной
  документации по этой теме ничего не найдено. Адаптер не вправе предполагать
  выравнивание для целей, требующих его (например, прямых сетевых буферов);
  на следующем этапе — проверка указателя в debug-сборке прототипа (блокер B3).

## Ресурсный бюджет: idle без CPU и лишней RAM

Требование проекта: смонтированный том в простое не должен жечь CPU и RAM.
Ниже — что подтверждено про механизмы WinFsp/крейта и проверяемые требования
к адаптеру. Неподтверждённое помечено как требующее проверки.

### Подтверждено по источникам

- Dispatcher-потоки в простое блокируются, а не крутятся: каждый поток пула
  «attempts to get the next IRP from the _Pending_ queue by executing a special
  DeviceIoControl (+FSP_FSCTL_TRANSACT+). This DeviceIoControl blocks the user
  mode file system thread» (WinFsp Design). Ожидание события — штатный путь
  WinFsp.
- Число dispatcher-потоков задаётся явно: `start_with_threads(n)` у хоста;
  `start()` — дефолт. Нативно (`FspFileSystemStartDispatcher`): значение 0 —
  «will create a default number of threads». Численный дефолт в заголовках не
  указан (B4).
- Очередь ограничена параметрами тома: `irp_capacity` от 100 до 1000 IRP;
  `irp_timeout` от 60000 до 600000 мс (docs.rs, дословно выше). Это верхний
  предел числа одновременно висящих запросов, а не фоновой нагрузки.
- Асинхронный путь не поллит результат: колбэк возвращает `STATUS_PENDING`,
  завершение приходит позже через `FspFileSystemSendResponse`, а ожидание
  дренирования при остановке хоста — `Condvar::wait` барьера задач.
- Цена асинхронной операции во фреймворке: снимок запроса и owned-ответ
  (`VariableSizedBox` размером `FSP_FSCTL_TRANSACT_RSP_SIZEMAX`). Нативно
  `FSP_FSCTL_TRANSACT_RSP_SIZEMAX` — `#define FSP_FSCTL_TRANSACT_RSP_SIZEMAX
  (16 * 1024)`, запрос — `(16 * 1024 - 64)`. То есть каждая асинхронная
  read/write/read_directory операция аллоцирует порядка 16 КиБ на ответ плюс
  снимок запроса в куче (точный размер снимка равен `Size` запроса конкретной
  операции). В простое операций нет — аллокаций нет. Синхронный путь переиспользует
  буферы dispatcher-цикла (цитата про переиспользование буферов выше).
- Единственный периодический механизм в крейте — notify-timer:
  `FileSystemHost::new_with_timer` / `new_with_timer_async<R, const INTERVAL: u32>`
  создаёт Windows threadpool timer (`CreateThreadpoolTimer` +
  `SetThreadpoolTimer` с периодом `INTERVAL` мс); колбэк на каждый тик вызывает
  `should_notify()` и при `Some` публикует уведомления. Это периодическое
  пробуждение по таймеру даже в простое, стоимость зависит от `INTERVAL`.
  Обратной event-driven выдачи `Notifier` вне этого колбэка в публичном API не
  найдено: структура `Notifier(pub(crate) *mut FSP_FILE_SYSTEM)` создаётся
  внутри крейта (B7).

### Проверяемые требования к адаптеру

1. Idle CPU ~0%: запрещены busy-loop, polling-циклы и периодические таймеры в
   адаптере. Работа — только от событий WinFsp (колбэки диспетчера), каналов
   внутри runtime и завершений I/O хранилища. Любой `tokio::time::interval` и
   `sleep`-цикл в фоне запрещён; таймауты допустимы только внутри конкретной
   операции (например, deadline сетевого запроса) и снимаются по её завершении.
2. Notify-timer не использовать с малым интервалом. Либо уведомления не
   включаются вовсе (принимается устаревание вида Explorer до следующего
   обращения), либо `INTERVAL` выбирается явно большим и его цена (частота
   пробуждений в секунду) фиксируется в решении по адаптеру. Тихий опрос
   `should_notify` каждые десятки миллисекунд в простое недопустим.
3. Число рабочих потоков ограничено и зафиксировано конфигурацией:
   dispatcher-потоки WinFsp (`start_with_threads(n)` с явным n, а не дефолт 0 —
   пока дефолт нативно не измерен, блокер B4), воркеры runtime Tokio для
   `spawn_task` (конфигурируемый лимит, не «сколько ядер без предела»), без
   дополнительных собственных пулов потоков в адаптере.
4. Конкурентность ограничена в обоих контурах: `irp_capacity` тома (100–1000)
   задаёт потолок висящих IRP; внутри адаптера — отдельный явный лимит
   параллельных асинхронных операций/admission queues с возвратом backpressure
   вызывающей стороне, а не неограниченный `tokio::spawn` на каждый запрос.
5. Буферы не аллоцируются вхолостую: на каждый вызов адаптер не создаёт промежуточных
   `Vec`/копий сверх неизбежного снимка фреймворка (~16 КиБ на асинхронную
   операцию); данные по возможности идут напрямую между IRP-буфером WinFsp и
   буфером запроса хранилища кусками по операциям, а не полной копией файла.
   Каталоги переиспользуют `DirBuffer`, принадлежащий драйверу (документация
   крейта: буфер «managed completely by the filesystem driver» и защищён
   внутренним SRW-lock на время записи).
6. Память в простое ограничена статикой: код, таблицы и настроенные кэши;
   рост памяти в простое (без обращений к тому) считается дефектом. Приёмка —
   отдельный idle-тест следующего этапа: смонтировать том, не трогать его
   N минут, измерить CPU процесса и размер рабочего множества; целевые значения
   «CPU ~0%» и «RSS не растёт» фиксируются до прогона, а не постфактум.
7. Остановка без зависания и без поллинга: вызывающий код останавливает хост
   (`stop`/`unmount`/drop), фреймворк дренирует задачи через Condvar-барьер;
   адаптер не должен держать задачи вечно — у каждой операции хранилища есть
   собственный ограниченный deadline, иначе дренирование встанет.

### Требует проверки на следующем этапе

- Фактическое число dispatcher-потоков при ThreadCount=0 и их суммарный idle-CPU
  (B4).
- Idle-CPU/RSS смонтированного референсного memfs из репозитория как базовая линия
  «здорового» WinFsp-процесса, затем адаптера.
- Доступность event-driven уведомлений без периодического таймера (B7).

## Известные подводные камни (сводка)

- Паника в колбэке трейта превращается в `STATUS_NONCONTINUABLE_EXCEPTION` у
  приложения (0xC0000025).
- `FspError::IO` с неподдерживаемым `ErrorKind` паникует при конвертации в
  NTSTATUS (docs.rs дословно).
- Удержание указателей на request/response буферы через `.await` небезопасно:
  буферы переиспользуются циклом диспетчера между IRP.
- `FileContext` доступен только через `&self` с любых потоков; мутабельность —
  только interior mutability (docs.rs: «the filesystem driver can call any of
  the trait methods on any thread»). При `FineGuard` и тип ФС, и `FileContext`
  обязаны быть `Sync`.
- Не вызывать `FspFileSystemStopServiceIfNecessary` внутри `dispatcher_stopped`.
- Собирать хост нужно внутри контекста службы: «A `FileSystemHost` should start
  within the context of a service.»
- kernel-mode файловые системы крейт официально не поддерживает
  (`fsext_control_code` должен быть 0).

## Что не подтверждено: блокеры для следующего этапа

| # | Вопрос | Что именно проверить |
|---|---|---|
| B1 | Крейт собран против WinFsp 2.1, последний runtime — 2.2 | Сммонтировать том крейтом 0.13.3 на runtime 2.2; отдельно собрать с `system` против заголовков 2.2. До проверки runtime в дистрибутиве фиксируется как 2.1 или 2.2 по результатам теста, а не предположения |
| B2 | Кто принуждает share modes и byte-range locks | Поведенческие тесты: несовместимые share-открытия одного файла, запись под read-lock; зафиксировать коды ошибок приложению |
| B3 | Выравнивание read/write буферов | В debug-прототипе печатать/асертить адрес и длину буферов в `read`/`write` |
| B4 | Дефолтное число dispatcher-потоков (ThreadCount=0) и idle-CPU | Подсчёт потоков процесса и замер CPU/RSS в простое у референсного memfs |
| B5 | Мост синхронных колбэков к Tokio | Прототип: чем обслуживать S3-вызовы из `create`/`open` (async-тракт их не покрывает). `block_on` с dispatcher-потока в референсах отсутствует — допустимость доказывается экспериментом, не предположением |
| B6 | Отмена pending IRP ядром (закрытие хэндла во время read) | Тест: висящий read → закрытие файла → поведение и время завершения IRP |
| B7 | Уведомления без периодического таймера | Подтвердить, что `Notifier` извне timer-колбэка получить нельзя; выбрать: нет уведомлений или большой `INTERVAL` |
| B8 | Нужен ли ручной `winfsp_link_delayload()` при 0.13.3, если `winfsp-sys` уже добавляет delay-load | Экспериментальная сборка memfs-образца из репозитория в чистом окружении |

## Альтернативные готовые пакеты (поиск перед своим велосипедом)

Поиск по crates.io (`q=winfsp`) дал, в частности, `winfsp_wrs 0.4.1`
(2026-01-05, edition 2021, лицензия MIT, репозиторий Scille/winfsp_wrs) —
второй независимый враппер поверх WinFsp. Его API в этом исследовании не
верифицировался; выбран крейт `winfsp 0.13.3+winfsp-2.1`, потому что по нему
есть docs.rs, референсные реализации memfs/ntptfs внутри того же репозитория
и асинхронный трейт с описанной моделью запуска задач. Свой FFI-слой поверх
`winfsp-sys 0.12.2+winfsp-2.1` не нужен: публичный safe API закрывает все
операции одного тома, перечисленные выше.
