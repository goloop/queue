[![Go Reference](https://pkg.go.dev/badge/github.com/goloop/queue.svg)](https://pkg.go.dev/github.com/goloop/queue) [MIT](LICENSE)

# queue

[English](README.md)

`queue` виконує типізовані фонові завдання в PostgreSQL. Для зміни даних
застосунку й додавання завдань використовуй одну `*sql.Tx`. Після фіксації
транзакції обидві зміни стають видимими одночасно. Відкат скасовує обидві.

Виконавець бере завдання в короткій транзакції, а код Go запускає вже
поза нею. Якщо виконавець перестане поновлювати оренду, роботу зможе
перебрати інший. Номер покоління захищає новіший результат від запізнілого
запису попереднього виконавця.

## Встановлення

```shell
go get github.com/goloop/queue
```

Потрібен Go 1.24 або новіший і пул підключень до PostgreSQL, який відкриває
твій застосунок. Модуль імпортує тільки стандартну бібліотеку Go. Спосіб
підключення `database/sql` до PostgreSQL обираєш у застосунку.

## Швидкий старт

Припустімо, після редагування звіт треба перерахувати. Передай функцію
перерахунку виконавцеві. Черга збереже ідентифікатор звіту у форматі JSON.
Виконавець отримає типізований `Rebuild` і контекст з обмеженням часу.

```go
package reports

import (
    "context"
    "database/sql"

    "github.com/goloop/queue"
)

type Rebuild struct {
    ReportID int64 `json:"report_id"`
}

func (Rebuild) Kind() string { return "report.rebuild" }

type Worker struct {
    Rebuild func(context.Context, int64) error
}

func (w Worker) Work(ctx context.Context, job *queue.Job[Rebuild]) error {
    return w.Rebuild(ctx, job.Args.ReportID)
}

func Start(ctx context.Context, db *sql.DB, w Worker) (*queue.Client, error) {
    if err := queue.Migrate(ctx, db, "queue"); err != nil {
        return nil, err
    }
    workers := queue.NewWorkers()
    if err := queue.Register(workers, w); err != nil {
        return nil, err
    }
    c, err := queue.NewClient(db, queue.Config{
        Workers: workers,
        Queues: map[string]queue.QueueConfig{
            "default": {MaxWorkers: 4},
        },
    })
    if err != nil {
        return nil, err
    }
    if err := c.Start(ctx); err != nil {
        return nil, err
    }
    return c, nil
}
```

Таблиця `reports(id, dirty)` належить застосунку. У межах однієї транзакції
оновлюємо звіт і ставимо завдання в чергу. Якщо звіту немає, функція
поверне `sql.ErrNoRows` ще до вставлення завдання.

```go
func MarkDirty(ctx context.Context, db *sql.DB, c *queue.Client, id int64) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    const update = "UPDATE reports SET dirty = true WHERE id = $1 RETURNING id"
    if err := tx.QueryRowContext(ctx, update, id).Scan(&id); err != nil {
        return err
    }
    _, err = c.InsertTx(ctx, tx, Rebuild{ReportID: id}, &queue.InsertOptions{
        MaxAttempts: 3,
    })
    if err != nil {
        return err
    }
    return tx.Commit()
}
```

Якщо процес лише додає завдання, після міграції достатньо викликати
`queue.NewClient(db, queue.Config{})`. Виклик `Start` не потрібен.
`InsertMany` повертає результати в порядку вхідних даних. Якщо потрібна
лише кількість нових завдань, скористайся `InsertManyCount`. Дублікати
не збільшують лічильник. Обидва методи записують усю групу атомарно.

```go
func EnqueueReports(ctx context.Context, tx *sql.Tx, c *queue.Client, ids []int64) (int64, error) {
    jobs := make([]queue.InsertParams, len(ids))
    for i, id := range ids {
        jobs[i].Args = Rebuild{ReportID: id}
    }
    return c.InsertManyCountTx(ctx, tx, jobs)
}
```

`InsertTx`, `InsertManyTx` та `InsertManyCountTx` використовують передану
транзакцію. Її фіксує або відкочує код, що викликав метод. Перед
оновленням прочитай про [міграції й блокування](DOC.UK.md#встановлення-та-зберігання).

## Запуск виконавців

- Передай у `Start` контекст, який скасовується за сигналом. Тоді клієнт
  припинить брати нові завдання й дасть завершити активні. Щоб дочекатися
  виконавців і запису результатів, передай у `Stop` окремий контекст із
  лімітом часу. `StopAndCancel` також скасовує контексти виконавців. В обох
  випадках клієнт записує результати, поки оренда чинна. Пул закриває застосунок.
- Після успіху поверни `nil`. Звичайна помилка спричиняє повторні спроби
  з випадковою складовою затримки. `queue.Cancel(err)` припиняє спроби.
  `queue.Snooze(delay)` відкладає те саме завдання й повертає спробу.
- Перед запуском клієнт перевіряє оренду й повертає невикористані спроби.
  У межах строку оренди він повторює невдалі спроби поновити її чи записати
  результат. Признач кожній зовнішній операції сталий ключ ідемпотентності.
  Після успіху операції процес може завершитися, перш ніж запише результат
  у PostgreSQL. Див. [Експлуатація черги](DOC.UK.md#експлуатація-черги).
- Опитування бази працює завжди. За наявності `Notifier` виконавці можуть
  прокинутися відразу після фіксації транзакції.

У [довіднику](DOC.UK.md) описано унікальність за полями JSON, строки
зберігання, керування завданнями, розклади, історію в SQL і
[допоміжні функції для тестів](DOC.UK.md#тестування).

## Разом із pgc

`queue` працює з будь-яким драйвером PostgreSQL для `database/sql`.
[pgc](https://github.com/goloop/pgc) добре його доповнює: пакет `pg` є
таким драйвером, а згенеровані методи запитів приймають ті самі `*sql.DB`
і `*sql.Tx`. Використовуй їх разом, коли завдання має зафіксуватися разом
із рядками, яких воно стосується.

```go
import (
    "database/sql"

    "github.com/goloop/pgc/pg"
    "github.com/goloop/queue"
)

func open(dsn string, workers *queue.Workers) (*sql.DB, *queue.Client, error) {
    cfg, err := pg.ParseConfig(dsn)
    if err != nil {
        return nil, nil, err
    }
    connector, err := pg.NewConnector(cfg)
    if err != nil {
        return nil, nil, err
    }
    pool := sql.OpenDB(connector)
    c, err := queue.NewClient(pool, queue.Config{
        Workers:  workers,
        Queues:   map[string]queue.QueueConfig{"default": {MaxWorkers: 4}},
        Notifier: connector,
    })
    if err != nil {
        pool.Close()
        return nil, nil, err
    }
    return pool, c, nil
}
```

Тут `db` - пакет, який генерує pgc, а `Welcome` - тип завдання з методом
`Kind()`. Користувач і завдання надіслати вітання зберігаються разом:

```go
func signUp(ctx context.Context, pool *sql.DB, c *queue.Client, email, name string) error {
    tx, err := pool.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    user, err := db.New(pool).WithTx(tx).CreateUser(ctx, email, name)
    if err != nil {
        return err
    }
    _, err = c.InsertTx(ctx, tx, Welcome{UserID: user.ID}, nil)
    if err != nil {
        return err
    }
    return tx.Commit()
}
```

- **Один пул.** Згенерований `db.New(pool)` і клієнт черги ділять його.
  У транзакції записуй рядки через `q.WithTx(tx)`, а завдання додавай
  через `c.InsertTx(ctx, tx, ...)`.
- **Пробудження.** `*pg.Connector` реалізує `queue.Notifier`, тож
  виконавець береться за завдання одразу після фіксації транзакції.
  Опитування бази працює й далі.
- **Дві історії міграцій.** `pgc migrate` відповідає за схему застосунку,
  `queue.Migrate` - за схему черги. Запускай обидві під час розгортання
  й не додавай таблиці черги до міграцій застосунку.
- **Зупинка.** Виклич `c.Stop` і закрий пул лише після його завершення,
  бо виконавці зберігають результати через той самий пул.
- **Запити до завдань.** Запит pgc може читати `queue.jobs` і
  `queue.attempts`. Перед `pgc generate` встанови схему черги в базі
  розробки. Змінюй завдання лише через клієнт.

Обирай за потребою: лише pgc для типізованих запитів без фонової роботи,
лише `queue` на драйвері, який уже маєш, або обидва, коли запит має
зберегти дані й запланувати роботу атомарно.

## Тести

```shell
make check
make race
make fuzz
```

Тести пакета працюють без бази даних.

## Ліцензія

MIT. Дивись [LICENSE](LICENSE) і [CHANGELOG.md](CHANGELOG.md).
