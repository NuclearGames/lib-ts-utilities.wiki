# Клиентская сторона ArpIntegration

По текущим заветам, у `ArpIntegration` задачи следующие:

1. Передать модулю `Core` информацию о том, что система поднялась (`Arp.WakeUpNotify`)
2. Передать модулю `Core` запрос (`Arp.HealthStateSubscribe(ArpHealthStateSubscribeRequest)`) с списком тех сервисов, о которых данный модуль хочет быть вкурсе, живы они или нет, можно с ними устанаВливать соединение или нельзя. В ответ на этот запрос модуль Core открывает поток (`stream ArpHealthStateSubscribeResponse`), в который начинает стримить состояние сервисов (модуль `Core` типа об этом знает).
3. При изменении состояния какого-либо модуля передавать эту информацию заинтересованным подсистемам, чтобы те уже закрывали соединение и не пытались отправить объекты.

Итак, как мы все это делаем...:

Считаю, что вся эта работа должна осуществляться отдельным "сопроцессом" (один из запускаемых процессов). 
Этот сопроцесс знает:
1. **Какие модули** будут интересны **каким сопроцессам**
2. Куда отправлять запросы `Arp.WakeUpNotify` и `Arp.HealthStateSubscribe`
3. Куда отдавать результаты с принятого потока (каким сопроцессам в какие каналы)

Пункты 1 и 3, о которых знает сопроцесс, строятся на сформированной в коде таблице. Данная таблица отличается в реализациях `IncomeDbGateway` и `OutcomeDbGateway`. Поэтому в базовый реализации этого сопроцесса заполнение таблицы должны быть возложено на абстрактный метод, который вызывается уже из базовой реализации.

Для пункта 2 требуется адрес, на котором лежит сервер модуля `Core`. Хотя адрес в реализациях `IncomeDbGateway` и `OutcomeDbGateway` не отличается, но вот различен в связи со средой выполнения (`Prod` или `Test`). Поэтому получение адреса так же возлагаем на абстрактную функцию.

В остальном мы можем сформировать базовый абстрактный сопроцесс, который как раз будет выполнять первые 3 пункта задачи.

---

Возможно для вспомогательного понимания концепции построения следую изучить варинт реализации на [`.NET`](https://github.com/NuclearGames/libs-asp-utilities/wiki/ArpIntegration-ClientSide#%D0%BA%D0%BB%D0%B8%D0%B5%D0%BD%D1%82%D1%81%D0%BA%D0%B0%D1%8F-%D1%81%D1%82%D0%BE%D1%80%D0%BE%D0%BD%D0%B0-arpintegration) + более детально изучить принципы построения [многопроцессного приложения на TS](https://github.com/NuclearGames/lib-ts-multiprocess) и [пример использования](https://github.com/NuclearGames/lib-ts-multiprocess/tree/main/src/__example__).

# Реализация

## Index

1. Сначала (на всех процессах - до `ThreadManager.runApp`) выполняется `ArpIntegration.useOptions()`, куда устанавливаются данные о коммуникации (номера сообщений и номер процесса, где будет сидеть `ARP-клиент`). А также словарь `<Номер процесса> - <набор сервисов>`, которые ему интересны.
2. Потом пример создает потоки и каналы связи
3. Затем выкачивает лутбокс и кладет его в `ArpServiceMapSettings`. Этот класс принимает в конструктор словарь `<сервис> - <http://127.....:....>` и перед тем как положить в свое поле убирает префиксы `http://`, потому что в TS они не нужны. Адреса из мапы используются как адрес запускаемого на TS сервиса и как адрес Core.
4. Потом добавляются `HealthChecks`'ы (как было). 
5. Потом стартует сервис
    1. Который запускает на одном из сопроцессов таск, где будет жить ARP клиент. Сюда надо передать объект с данными: 
        1. адрес Core 
        2. идентификатор этого сервиса.
    2. А на другом где клиент жить не будет, но этому сопроцессу состояния сервисов нужны.

```
// Название этого сервиса.
const SERVICE_ID = "IncomeDbGateway";
// Название Core сервиса.
const CORE_SERVICE_ID = "Core";

export enum ThreadIds {
    ArpClient = 1,
    Test = 2
}

export enum TaskIds {
    ArpClient = 1,
    Test = 2
}

export enum MessageCodes {
    ArpServiceStatusChange = 0,
    GetCurrentStatuses = 1
}

enum HealthChecksIds {
    SomeCheck = 1,
    AnotherCheck = 2,
}

// Инициализация процессов.
ThreadManager.setIndexFile("./lib/index.js");
ThreadManager.registerTask(TaskIds.ArpClient, TestArpTask);
ThreadManager.registerTask(TaskIds.Test, TestTask);

// Инициализация ARP.
ArpIntegration.useOptions(new ArpOptions(
    ThreadIds.ArpClient,
    MessageCodes.ArpServiceStatusChange,
    MessageCodes.GetCurrentStatuses,
    new Map<number, Set<string>>([
        [ThreadIds.Test, new Set<string>(["Core", "IncomeDbGateway"])]
    ])));

// Запускаем логику главного потока (здесь вилка на главный процесс и подпроцессы).
ThreadManager.runApp(async () => {
    // Создаем потоки.
    const threadMap = new Map((await Promise.all([
        ThreadManager.createThread(),
        ThreadManager.createThread()
    ])).map(x => [x.threadId, x]));

    // Создаем каналы связи между потоками.
    await Promise.all([
        ThreadManager.createMessageChannel(threadMap.get(ThreadIds.ArpClient)!, threadMap.get(ThreadIds.Test)!)
    ]);

    // Качаем лутбокс и создаем словарь адресов сервисов.
    LockBoxConfigurator.useOptions(new LockBoxConfiguratorOptions("WarplaneMM", "-"));
    await LockBoxConfiguratorUtilities.configureYandexCloudSecretsDefault("./.secrets/example.appsettings.json");
    const serviceAddressMap = new ArpServiceMapSettings(LockBoxConfigurator.getSectionEntriesMap("ServiceMap"));

    // Достаем адреса этого сервиса и Core.
    const serverAddress = serviceAddressMap.getRequiredServiceHost(SERVICE_ID)!;
    const coreAddress = serviceAddressMap.getRequiredServiceHost(CORE_SERVICE_ID)!;

    // Добавляем проверки.
    GrpcHealthChecks.setHealthCheck(HealthChecksIds.SomeCheck, async () => someCheckResult);

    const server = new Server();

    // Регистрируем сервис проверок здоровья.
    GrpcHealthChecks.mapService(server);

    server.bindAsync(serverAddress, ServerCredentials.createInsecure(), () => {
        server.start();
        console.log(`server is running on ${serverAddress}`);

        // Запускаем цикл проверок здоровья.
        GrpcHealthChecks.startLoop();

        // Запускаем ARP клиент.
        threadMap.get(ThreadIds.ArpClient)!.runTask(TaskIds.ArpClient, new ArpIntegrationClientArgs(coreAddress, SERVICE_ID));

        // Запускаем тестовую задачу на процессе.
        threadMap.get(ThreadIds.Test)!.runTask(TaskIds.Test, null!);

        // Для теста хелс чеков.
        test();
    });
});
```

## TestArpTask 

Это пример таска, где живет `ARP-клиент`. Надо внутри таска просто создать объект клиента и пнуть его `perform`, передав туда данные описанные выше. Еще надо перепнуть `onMessage()` (это метод куда приходят сообщения от процессов) в `ArpClient.onMessage`. Дальше он сам разбирается и в этом же процессе можно запустить еще какую-то логику. 

```
/**
 * Пример таска, который запускает клиент ARP.
 */
export class TestArpTask implements IThreadTask {
    // ARP клиент.
    private _arpClient = new ArpIntegrationClient();

    async perform(context: IThreadTaskContext, args: any): Promise<void> {
        // Подписка на изменение статуса сервисов.
        this._arpClient.collection.onStatusChanged.on(serviceStatusChangedArgs => {
            console.log(`  [ARP Process] Service status changed: ${serviceStatusChangedArgs.serviceId} - ${serviceStatusChangedArgs.status}`);
        });

        // Если аргументы таска включает не только аргументы ARP,
        // то доставать аргументы ARP из общего объекта args.
        // Можно выполнять параллельно с другой логикой.
        // await будет крутится пока не кончится поток HealthStateSubscribe.
        await this._arpClient.perform(new ArpTaskIntegrationArgs(context.sendMessage.bind(context), context.hasMessagePort.bind(context)), args);
        
        // Помечаем таск завершенным.
        context.markFinished();
    }

    onMessage(message: ThreadMessage): void {
        // Нужно перекидывать сообщение в ARPClient.
        this._arpClient.onMessage(message);
    }
}
```

## TestTask 

Это пример таска, где живет `ArpHandler` - штука, которая имеет коллекцию сервисов и их состояний (как и `ARP-клиент`), но получает данные от `ARP-клиент`, а не от `Core-сервиса`.

Также нужно прокинуть onMessage() в него.

```
/**
 * Пример таска, который не запускает клиента ARP, но использует его данные.
 */
export class TestTask implements IThreadTask {
    // Представительство ARP на потоках, где нет ARP клиента.
    private _arpHandler = new ArpIntegrationHandler();

    async perform(context: IThreadTaskContext, args: any): Promise<void> {
        // Инициализация обработчика.
        // Будут запрошены актуальные состояния сервисов.
        this._arpHandler.initialize(new ArpTaskIntegrationArgs(context.sendMessage.bind(context), context.hasMessagePort.bind(context)));

        // Подписка на изменение статуса сервисов.
        this._arpHandler.collection.onStatusChanged.on(args => {
            console.log(`  [Test Process] Service status changed: ${args.serviceId} - ${args.status}`);
        });
    }

    onMessage(message: ThreadMessage): void {
        // Нужно перекидывать сообщение в ARPHandler.
        this._arpHandler.onMessage(message);
    }
}
```


## Процесс взаимодействия `ArpClient` и `ArpHandler`

Работает это так:

1. `ArpHandler` при запуске отправляет сообщение сопроцессу, на котором сидит `ArpClient`
2. Сообщение прокидывается в `ArpClient.onMessage()`, и этот клиент отправляет запрашивающему сопроцессу (на котором висит `ArpHandler`) актуальные состояния сервисов, которые интересны этому сопроцессу (список интересных сопроцессу сервисов лежит в заботливо заранее собранном `ArpIntegration.getOptions`). 
3. Когда приходит новое значение по стриму, `ArpClient` рассылает сообщения всем процессам, которым интересен этот сервис. 

Чтобы выяснить, жив какой-то конкретный сервис или нет, нужно обратиться к `ArpHandler.collection()`, который уже имеет ряд методов для проверки/чтения состояний сторонних сервисов