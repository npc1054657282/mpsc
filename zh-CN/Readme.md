# 无锁mpsc ringbuffer技术分享

## 为什么是mpsc？

生产者-消费者问题是并发编程基础普遍的模式。而mpsc虽然只是该问题的一种特定形式，但是在数据结构的角度看，可以认为mpsc是复杂生产者-消费者问题的底层母题。

为什么？因为多生产者的并发竞争类似于写者竞争，每个生产者总是独占资源。这种行为模式是固定的，所有生产者都遵循相同的竞争协议。而多消费者则不然，它们的行为模式会随着需求的不同产生很大不同。在某些需求中，多个消费者共享资源，彼此不存在竞争关系（发布-订阅模型；事件系统）。在另一些需求中，消费者独占产品，多个消费者彼此竞争（线程池；负载均衡请求处理）。存在一些更复杂的消费者需求，如消费者分组，组间竞争独占产品，而组内共享产品；又如基于内容路由产品。

对于多消费者完全共享，或完全独占的需求，可以基于mpsc进行衍生得到。例如，对于消费者完全共享的需求，由于消费者之间无需竞争，因此仅需要对mpsc做简单扩展。而对于消费者完全独占的需求，此时，生产者与消费者在此需求中完全对称，我们可以基于从spsc到mpsc中对生产者的改造，以同样的模式改造消费者端。

对于更复杂的消费者，如基于内容路由的模式，我们可以将这个任务进一步拆分为mpsc+spmc的组合。其中，mpsc决定了底层的数据结构，而spmc针对不同的消费者需求进行产品消费逻辑的路由转发。

一个例子是disruptor 4.x：曾经，disruptor存在`EventHandler`和`WorkHandler`两种消费者模式，其中`WorkHandler`在底层原生支持消费者独占产品。而4.x版本起，disruptor在#323中移除`WorkHandler`和`WorkPool`，消费者独占模式从此依赖于`EventHandler`的路由转发实现。现在，disruptor的底层相当于一个包含单生产者spsc与多生产者mpsc两种实现的ringbuffer。

``` java
    public static <E> RingBuffer<E> create(
        final ProducerType producerType,
        final EventFactory<E> factory,
        final int bufferSize,
        final WaitStrategy waitStrategy)
    {
        switch (producerType)
        {
            case SINGLE:
                return createSingleProducer(factory, bufferSize, waitStrategy);
            case MULTI:
                return createMultiProducer(factory, bufferSize, waitStrategy);
            default:
                throw new IllegalStateException(producerType.toString());
        }
    }
```

因此，我们可以认为，mpsc技术是复杂生产者-消费者问题的一个关键公约数。这些问题多数可以通过将“底层mpsc ringbuffer数据结构实现”与“上层消费需求”解耦拆分，而mpsc ringbuffer是这些需求的共通问题。

## 生产和消费什么？

在不同的需求下，生产者-消费者问题生产/消费的内容固然是大相径庭的。但是，总体而言，它们的内容差别的关键在于粒度。对此，可以分为两类：

- 生产/消费小单元，但是一次批量生产/消费多个。
- 生产/消费大块单元，一次只生产/消费一个。

前者拥有最好的灵活性与内存利用率：允许对生产/消费流进行细粒度的控制。但是，这种模式下，生产与消费仅支持批量拷贝，若选择就地读写将产生性能问题。而批量申请，在边缘情况的通知中，也会引发更多竞争。相关问题将在后文讨论。

而后者可能会引起内存浪费（未用满大块单元），换来的则是简化的内存管理与边缘并发控制，就地读写的支持，以及一些实现下原子操作量的降低。

从我的行文可以看出，我明显更倾向于后一种生产/消费内容的方式。我们将在后文讨论基于这两种不同的生产/消费内容方式的思想对mpsc的实现的影响。

## 从spsc开始

mpsc与spsc有许多不同，但是，它们面对的一些基础问题是相同的。这里推荐CppCon的一个spsc实现演讲[《Single Producer Single Consumer Lock-free FIFO From the Ground Up》](https://www.youtube.com/watch?v=K3P_Lmq6pw0)。这里将用文字重复spsc实现中要注意的一些问题。

### 使用ring buffer

对于存在存储上限的内容，事先分配所需上限的内存，以数组的形式访问是追求高性能场景下的首选方案。自动扩容的链表显然是更差的方案：更多的内存分配与释放开销，分配结果位置不集中，更容易造成缓存不命中。唯一的优势可能是没有上限——但这未必是一个优势：在生产者-消费者模型中，如果一段时间内生产的速度超过消费的速度，没有上限限制的生产可能轻易将内存耗尽。而有上限的反压机制才是我们真正需要的。因此，链表式的消息队列其实是一个一无是处的实现，使用环形缓冲区ring buffer是共识。

环形缓冲区ring buffer应该是一个大家都不陌生的概念。生产者与消费者各自持有一个游标，当生产者生产后，自增其游标。消费者消费后，自增其游标。`游标 mod 容量`即为环形缓冲区的下标索引。当`生产者游标 == 消费者游标`时，消费者认为当前环形缓冲区是空的，需要等待生产者生产。当`消费者游标 + 容量 == 生产者游标`时，生产者认为当前缓冲区是满的，需要等待消费者消费。

在环形缓冲区中，为了获取索引，`mod`是需要频繁进行的操作。但只要将容量设定为2的幂次，`mod`操作即可被大幅优化为掩码位运算。在此基础上，我们可以认为，游标序列号的大小只需要足够容纳环形缓冲区容量的两倍即可。例如，如果容量为128，那么消费者和生产者的游标只需要使用u8，即0~255，即足以基于环绕加法表示所有所需情况。但是，此处对于游标自身大小的优化是无意义的，后文将讨论。

### 原子量与内存序

在spsc中，数据竞争点主要位于游标上：消费者修改`consume_cursor`，生产者读取它以判断当前是否满。生产者修改`produce_cursor`，消费者读取它以判断当前是否空。假若它们并非原子量，将可能存在以下现象：消费者先修改`consumer_cursor`，然后才进行实际消费，导致生产者提前以为队列非满，进而在消费者正在消费的槽位进行生产。反之亦然。出现这些现象的原因在于，对于非原子量，cpu不作对它们的读写何时可见的保证，因此会随意进行指令重排，如将对`consumer_cursor`的修改进行提前。指定原子量读写的内存序将阻止这一现象发生。对游标的`store`操作指定`.release`内存序，将确保对生产/消费资源的读写不会被重排到写游标之后。对游标的`load`操作指定`.acquire`内存序，将确保对生产/消费资源的读写不会被重排到检查游标之前。

### 用本地缓存减少游标读取

消费者关心何时队列空；生产者关心何时队列满。尽管它们的判断依赖于游标，但是很明显，它们并没有必要总是时刻读取游标。当生产者读取当前的消费者游标时，直至其生产到`消费者游标缓存 环绕+ 容量`为止，都没有必要再次读取游标检查队列是否满。同理，当消费者消费至`生产者游标缓存`为止，也无需检查队列是否空。

### 伪共享问题

对不同的线程而言，内存读写的实际同步最小单位是缓存行——对于现代的cpu是64字节或者128字节。缓存行上的一个量被某线程修改时，实际上该缓存行的所有量对于其他线程都失效了，必须花费数百生命周期重新读取失效的缓存。

对于生产者游标和消费者游标，我们假设它们被设计为极限低内存大小，1字节的u8。那么，它们在内存布局上极有可能紧挨着：

![游标间的伪共享问题](游标间的伪共享问题.png)

现在，ring buffer中剩余的空间还很多，理论上，生产者很长一段时间内都不需要检查`consumer_cursor`，只需要在每次生产后修改自己的`producer_cursor`就够了。而消费者对于`producer_cursor`的行为是只读的，原则上不可能对生产者修改`producer_cursor`的行为产生任何性能影响。

然而，由于消费者每次消费完以后修改了消费者游标，而消费者游标与生产者游标在同一缓存行，导致消费者对`consumer_cursor`的修改影响了`producer_cursor`。当生产者下次修改自己的`producer_cursor`时，其对应的缓存行被标记为失效，导致生产者必须更新缓存行才能继续修改，大幅拖累效率。

为了阻止这种现象发生，`consumer_cursor`与`producer_cursor`都必须独占缓存行。disruptor的解决方法是在变量前添加64字节的pad：

``` java
protected byte
        p10, p11, p12, p13, p14, p15, p16, p17,
        p20, p21, p22, p23, p24, p25, p26, p27,
        p30, p31, p32, p33, p34, p35, p36, p37,
        p40, p41, p42, p43, p44, p45, p46, p47,
        p50, p51, p52, p53, p54, p55, p56, p57,
        p60, p61, p62, p63, p64, p65, p66, p67,
        p70, p71, p72, p73, p74, p75, p76, p77;
```

而对于能够指定对齐的语言，只要通过设置对齐即可控制其缓存行独占性。这是因此前述游标占用内存大小的优化毫无意义的原因。

伪共享问题并非仅发生在原子量之间，非原子量尽管并不有可见性保证，但是伪共享依旧会使缓存行失效导致性能问题产生。这可能发生在ring buffer的缓冲区元素本体之间。

![环形缓冲区元素内部伪共享问题](环形缓冲区元素内部伪共享问题.png)

假定一个ring buffer实现中，每个元素槽位为8字节，缓存行为64字节。生产者正在为125-127槽位进行写入，消费者正在120-121槽位进行读取。每次125-127槽位的写入都会导致120-121读取时的缓存行失效，拖累读取性能。

对此，解决方案有3：

- 要求每次生产/消费必须批量申请覆盖整个缓存行。
- 禁止就地读取/写入，每次批量生产/消费时，必须一次性拷贝式地读取/写入，将写共享的影响降至最低。
- 直接将单次生产/消费的对象设计为覆盖整个缓存行的大对象。

第一种解决方案本质上消解了小对象的灵活性，与直接使用大对象无异。方案二的拷贝式读写api设计是目前的主流方案。而我个人更倾向于方案三。

### 无锁队列在边缘的等待方案

尽管无锁队列的严格定义要求不使用互斥锁与信号量等导致线程阻塞的原语，理想情况下仅依赖于原子操作处理并发。但是，面对边缘情况，原子操作无法解决问题。当队列空或队列满时，需要依赖忙等自旋、阻塞等待通知、异步执行等方案处理。

理想的处理方式是将无锁队列本身与等待机制解耦，在一种无锁队列实现的基础上构造多种等待方案。但是，在无锁队列的设计过程中，依旧要考虑各种等待方案的实现方式是否可行合理。

## 从单生产者到多生产者

spsc与mpsc的实现有哪些决定性的不同？产生了哪些新的问题？

### 游标的分化：对生产者而言，“申请游标”更重要

在spsc中，生产者与消费者都只需要修改一个游标。这个游标主要是给对方看的。生产者只关心消费者什么时候消费完了，消费者只关心生产者什么时候生产完了。因此，双方维护的游标都是“完成游标”。

这个场景下，消费者也不关心生产者什么时候申请得到一个槽位执行写入，生产者也不关心消费者什么时候得到一个槽位对自己的产品开始消费。因此“申请游标”的概念被隐藏了。

而在多生产者模式下，生产者之间开始互相竞争了，因此，对生产者而言，除了关心队列何时满，更需要关注“自己将要申请到的槽位是什么”，此时，申请游标成为了关键概念，如何竞争申请游标成为生产者的核心。而对于队列满的判定，各生产者一切照旧，依旧基于消费者完成游标。

### 对于消费者而言，没有一个确定的“生产者完成游标”了

尽管理想情况是，最早申请的生产者最早完成生产，但实际上，生产者完全没法做出这样的保证。完全可能发生如此场景：第一个申请得到槽位的生产者是一个很慢的生产者，其他生产者都生产了几十个产品了，这个生产者才刚刚生产完。消费者可消费的内容取决于最慢的生产者，但是消费者怎样知道最慢的生产者游标在哪里？

### 生产者数量固定吗？需要对mpsc ringbuffer登记吗？

在不同的场景，mpsc的生产者的诞生并不相同。有的场景下，多个生产者从事先就决定数量并创建，但也存在生产者允许在中途随时诞生或回收的场景。是否支持动态数目的生产者，也将影响mpsc的实现方案。总体上，我们希望尽可能让生产者的数量与mpsc ringbuffer解耦，生产者最好无需登记，只需要执行对应api就可以完成生产，而mpsc ringbuffer无需关心生产者从哪来，到哪去。

## 生产者申请游标的竞争方案

### CAS

CAS操作是生产者游标竞争最可靠的方案。它依赖于原子变量的`compare and swap`操作。在读取当前最新的申请游标并确定队列未满后，通过一次CAS操作确保不存在其他生产者正在竞争，获取自己事先预定想要获得的槽位序列号。假若失败，可能出于两种可能：1.有其他生产者竞争战胜了本生产者，导致申请游标移动了；2.CAS操作固有的小概率失败。不论是何种失败，重新确保队列未满后重复操作。这种方案保障生产者申请到的槽位不“超车”消费者。绝大多数现有的mpsc实现采取CAS方案实现生产者游标竞争。

#### CAS的ABA问题

在spsc中，我们曾认为，序列号可包含的数值为容量两倍即可，如容量128的mpsc队列，序列号类型为u8，从0~255回环即可。但是，这个思路在mpsc的CAS过程中，可能导致ABA问题。

当一个生产者判定当前队列非满，而正要准备执行CAS时，可能出现这么一个场景：这个时候此生产者被操作系统抢占了，等它回来准备继续cas的时候，没有注意到世界发生了沧海桑田的变化：其他所有生产者在这期间绕了mpsc整整两圈，`produce_cursor`恰好回到了它当时拿到的`produce_cursor`的位置，且此时刚好队列满了。这时候，这个倒霉的生产者继续cas：成功了！于是，它超车了，申请了一个消费者还在消费的槽位。

而要解决这个ABA方案并不困难：将序列号的类型设置为8字节的u64即可。一个u64大小的`Sequence`，即使每秒执行100亿次操作，也需要执行50年才会环绕。即使可能真的有项目跑50年，ABA现象也不可能因这50年而触发。

``` zig
fn probeProduceVacancy(cache_produce_cursor_to_claim: Sequence, cache_consume_cursor_to_release: Sequence) usize {
    // 由于produce_cursor与consume_cursor都是缓存值，且consume_cursor一般比produce_cursor旧。
    // 因此，可能存在差距过大，结果为负数的情况，此时判定为余量为0，故采用饱和减法。
    // 在默认的Sequence长度u64下，即使produce_cursor每秒可以增加100亿，也需要50年才能环绕一周。
    // 这意味着，除非某线程距离上次缓存consume_cursor过了50年才开始下一次操作，否则此处不可能有ABA现象。
    return capacity -| (cache_produce_cursor_to_claim -% cache_consume_cursor_to_release);
}
pub fn claimProduce(self: *@This(), cache: *ProducerLocal) !struct { ProduceTicket, *T } {
    // 由于`produce_cursor`会进行后续cas比较，此处的检查只需要弱序即可。
    var cache_produce_cursor = self.produce_cursor_to_claim.load(.monotonic);
    var cas_result: ?Sequence = undefined;
    var new_produce_cursor: Sequence = undefined;
    while (do: {
        // 缓存的`consume_cursor`与新获取的`produce_cursor`判定非满，则一定非满。
        // 否则，读取`consume_cursor`，如果仍然判定满，才是满。
        if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) == 0) {
            // 唯一与consume_cursor同步手段，`acquire`序必须。
            cache.consume_cursor_to_release = self.consume_cursor_to_release.load(.acquire);
            if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) == 0) return error.MpscQueueVacancyUnavailableForProducer;
        }
        new_produce_cursor = cache_produce_cursor +% 1;
        // claim阶段没有需要发布给consumer的数据（`probeProduceVacancyForConsumer`不需要尽可能新的数据），生产者cas竞争仅需要原子语义不需要内存可见性语义。
        // ABA安全依赖于`Sequence`长度，参见`probeProduceVacancy`。
        cas_result = self.produce_cursor_to_claim.cmpxchgWeak(cache_produce_cursor, new_produce_cursor, .monotonic, .monotonic);
        break :do cas_result != null;
    }) {
        cache_produce_cursor = cas_result.?;
    }
    const produce_ticket: ProduceTicket = .{
        .v = cache_produce_cursor,
        .cache = if (runtime_safety) cache else {},
    };
    if (runtime_safety) cache.unpublished_produce += 1;
    return .{ produce_ticket, &self.buf[produce_ticket.v & mask].item };
}
```

### fetch add与超车

另一种现实实现中相当罕见，但理论上并非不可能的行为：允许短暂的超车。

这种方案的思想是：利用原子量`fetch_add`直接预定生产行为，而不进行可能需要失败重置的cas行为。显然，这种行为并不安全，可能导致“超车”。

假定一个场景：生产者当前最新的申请游标是127，而消费者游标为0。此时，仅剩最后一个位置，多个生产者为此竞争——它们都认为此刻队列未满，并一起执行`fetch_add`。毫无疑问，它们都会成功，且有生产者会超车。但是，如果我们容忍申请到的“超车”槽位是允许行为的一部分，并把处理责任交给调用者，让调用者自行等待槽位可用呢？

答案是，这种方案并非完全不可行，但是，它把太多责任推给mpsc本体之外，让等待方案的实现变得困难。对于自旋和异步的方案，等待槽位可用的方案依然是可行的。但是对于阻塞通知方案，实现就产生了问题：消费者应该在什么时机，唤醒因超车而阻塞的生产者呢？消费者原本对于“超车”的生产者是无感知的，若希望消费者在消费了超车处生产者发送通知，则只得由生产者自己在相关位置主动注册唤醒逻辑。

在现实中，这种实现并非完全不存在，对此方案经过一番搜寻，发现的一个国人用go语言实现的无锁队列采用了该方案[`lockfree`](https://github.com/bruceshao/lockfree/blob/main/producer.go)。这个方案采用的等待机制是自旋锁，规避了此方案下等待机制的复杂性。

总体而言，使用cas还是更稳妥经典的选择，而这种基于fetch add的“先上车后补票”行为仍有待考察。

``` go
// Write 对象写入核心逻辑
// 首先会从序号产生器中获取一个序号，该序号由atomic自增，不会重复；
// 然后通过&运算获取该序号应该放入的位置pos；
// 通过循环的方式，判断对应pos位置是否可以写入内容，这个判断是通过available数组判断的；
// 如果无法写入则持续循环等待，直到可以写入为止，此处基于一种思想即写入的实时性，写入操作不需要等太久，因此此处是没有阻塞的，
// 仅仅通过调度让出的方式，进行一部分cpu让渡，防止持续占用cpu资源
// 获取到写入资格后将内容写入到ringbuffer，同时更新available数组，并且调用release，以便于释放消费端的阻塞等待
func (q *Producer[T]) Write(v T) error {
    if q.closed() {
        return ClosedError
    }
    next := q.seqer.wc.increment()
    for {
        // 判断是否可以写入
        r := atomic.LoadUint64(&q.seqer.rc) - 1
        if next <= r+q.capacity {
            // 可以写入数据，将数据写入到指定位置
            q.rbuf.write(next-1, v)
            // 释放，防止消费端阻塞
            q.blocks.release()
            return nil
        }
        runtime.Gosched()
        // 再次判断是否已关闭
        if q.closed() {
            return ClosedError
        }
    }
}
```

## 消费者如何确定可消费槽位？

这个问题，目前大体有两种思路，一种是延续“生产者完成游标”的思路，实现一个“最慢生产者扫描”。另一种方案则另辟赛道，抛弃了游标概念，基于available buffer实现。

### 最慢生产者扫描

此思路的一个好参照是[rmind](https://github.com/rmind/ringbuf)的实现。`rmind`是一个现代C语言的mpsc优秀实现，基于它的概念，最慢生产者的扫描方式可以如此进行：事先注册所有的生产者，当生产者分配得游标开始生产时，将此游标记录在`seen`中。当生产者生产完毕时，把`seen`重置为`MAX`。当消费者需要判定当前最远的可生产的位置时，遍历所有生产者的`seen`，选取其中最小的序列号，即为当前最慢生产者的序号。直至该序号为止，消费者都不用再搜索。

![最慢生产者图示](最慢生产者图示.png)

这个方案的优点明显：在理想状态，生产者生产效率明显高于消费者时，消费者需要扫描的次数较低。但有两个主要缺点，其一是性能不稳定，在消费者逼近慢速生产者时，性能抖动明显。其二是，这个方案要求注册所有生产者线程，如果要支持动态线程则需引入动态内存分配机制。

注：下面的rmind源码实现并没有采用序列号的概念，而是直接处理回环。

``` c
/*
 * ringbuf_produce: indicate the acquired range in the buffer is produced
 * and is ready to be consumed.
 */
void
ringbuf_produce(ringbuf_t *rbuf, ringbuf_worker_t *w)
{
    (void)rbuf;
    ASSERT(w->registered);
    ASSERT(w->seen_off != RBUF_OFF_MAX);
    atomic_store_explicit(&w->seen_off, RBUF_OFF_MAX, memory_order_release);
}

/*
 * ringbuf_consume: get a contiguous range which is ready to be consumed.
 */
size_t
ringbuf_consume(ringbuf_t *rbuf, size_t *offset)
{
    ringbuf_off_t written = rbuf->written, next, ready;
    size_t towrite;
retry:
    /*
     * Get the stable 'next' offset.  Note: stable_nextoff() issued
     * a load memory barrier.  The area between the 'written' offset
     * and the 'next' offset will be the *preliminary* target buffer
     * area to be consumed.
     */
    next = stable_nextoff(rbuf) & RBUF_OFF_MASK;
    if (written == next) {
        /* If producers did not advance, then nothing to do. */
        return 0;
    }

    /*
     * Observe the 'ready' offset of each producer.
     *
     * At this point, some producer might have already triggered the
     * wrap-around and some (or all) seen 'ready' values might be in
     * the range between 0 and 'written'.  We have to skip them.
     */
    ready = RBUF_OFF_MAX;

    for (unsigned i = 0; i < rbuf->nworkers; i++) {
        ringbuf_worker_t *w = &rbuf->workers[i];
        ringbuf_off_t seen_off;

        /*
         * Skip if the worker has not registered.
         *
         * Get a stable 'seen' value.  This is necessary since we
         * want to discard the stale 'seen' values.
         */
        if (!atomic_load_explicit(&w->registered, memory_order_relaxed))
            continue;
        seen_off = stable_seenoff(w);

        /*
         * Ignore the offsets after the possible wrap-around.
         * We are interested in the smallest seen offset that is
         * not behind the 'written' offset.
         */
        if (seen_off >= written) {
            ready = MIN(seen_off, ready);
        }
        ASSERT(ready >= written);
    }

    /*
     * Finally, we need to determine whether wrap-around occurred
     * and deduct the safe 'ready' offset.
     */
    if (next < written) {
        const ringbuf_off_t end = MIN(rbuf->space, rbuf->end);

        /*
         * Wrap-around case.  Check for the cut off first.
         *
         * Reset the 'written' offset if it reached the end of
         * the buffer or the 'end' offset (if set by a producer).
         * However, we must check that the producer is actually
         * done (the observed 'ready' offsets are clear).
         */
        if (ready == RBUF_OFF_MAX && written == end) {
            /*
             * Clear the 'end' offset if was set.
             */
            if (rbuf->end != RBUF_OFF_MAX) {
                rbuf->end = RBUF_OFF_MAX;
            }

            /*
             * Wrap-around the consumer and start from zero.
             */
            written = 0;
            atomic_store_explicit(&rbuf->written,
                written, memory_order_release);
            goto retry;
        }

        /*
         * We cannot wrap-around yet; there is data to consume at
         * the end.  The ready range is smallest of the observed
         * 'ready' or the 'end' offset.  If neither is set, then
         * the actual end of the buffer.
         */
        ASSERT(ready > next);
        ready = MIN(ready, end);
        ASSERT(ready >= written);
    } else {
        /*
         * Regular case.  Up to the observed 'ready' (if set)
         * or the 'next' offset.
         */
        ready = MIN(ready, next);
    }
    towrite = ready - written;
    *offset = written;

    ASSERT(ready >= written);
    ASSERT(towrite <= rbuf->space);
    return towrite;
}
```

### available buffer

available buffer是disruptor使用的机制，其概念比较简单粗暴：和ring buffer并行，有一个容量为capacity的available buffer。每当生产者成功生产一个元素，将生产者当前的序列号置于对应的available buffer中。如此，则消费者在检查当前槽位是否可消费时，只需检查对应的available buffer是否符合最新的游标序号。如果序号老旧，则说明此槽位仍未生产。

在[disruptor](https://github.com/LMAX-Exchange/disruptor/blob/master/src/main/java/com/lmax/disruptor/MultiProducerSequencer.java)中，available buffer的概念通过`arrayElementVarHandle`实现。这个概念基于`arrayElementVarHandle`实现，但是，`arrayElementVarHandle`并不解决伪共享问题。此处关于available buffer API的注释，我本以为他用了一种高明的方式消除了伪共享，但我目前尚未发现disruptor在消除available buffer自身伪共享问题上作出的努力。
即使此处未作特别处理，对available buffer自身伪共享解决方案也比较简单：总是批量生产/消费8的整数倍数的资源。

``` java
public final class MultiProducerSequencer extends AbstractSequencer
{
    private static final VarHandle AVAILABLE_ARRAY = MethodHandles.arrayElementVarHandle(int[].class);

    private final Sequence gatingSequenceCache = new Sequence(Sequencer.INITIAL_CURSOR_VALUE);

    // availableBuffer tracks the state of each ringbuffer slot
    // see below for more details on the approach
    private final int[] availableBuffer;
    private final int indexMask;
    private final int indexShift;
    ...
    /**
     * The below methods work on the availableBuffer flag.
     *
     * <p>The prime reason is to avoid a shared sequence object between publisher threads.
     * (Keeping single pointers tracking start and end would require coordination
     * between the threads).
     *
     * <p>--  Firstly we have the constraint that the delta between the cursor and minimum
     * gating sequence will never be larger than the buffer size (the code in
     * next/tryNext in the Sequence takes care of that).
     * -- Given that; take the sequence value and mask off the lower portion of the
     * sequence as the index into the buffer (indexMask). (aka modulo operator)
     * -- The upper portion of the sequence becomes the value to check for availability.
     * ie: it tells us how many times around the ring buffer we've been (aka division)
     * -- Because we can't wrap without the gating sequences moving forward (i.e. the
     * minimum gating sequence is effectively our last available position in the
     * buffer), when we have new data and successfully claimed a slot we can simply
     * write over the top.
     */
    private void setAvailable(final long sequence)
    {
        setAvailableBufferValue(calculateIndex(sequence), calculateAvailabilityFlag(sequence));
    }

    private void setAvailableBufferValue(final int index, final int flag)
    {
        AVAILABLE_ARRAY.setRelease(availableBuffer, index, flag);
    }
    ...
}
```

我的实际实现中，采纳了available的方案。这种方案性能稳定，没有抖动问题。而为了解决伪共享问题，我的方案是将available buffer拆分，每个available和产品对象放在一起。当生产者进行生产时，消费者虽然会访问`available`，但是由于是只读的，因此不会对生产者的性能产生影响。关于内存开销，available buffer的变体在压缩的情况下，可以做到每个`available`仅需1字节（实际是1位）即可实现所需功能。但实际情况中，考虑到产品对象大多至少以8字节对齐，且压缩体在运算过程中的移位也属于开销，因此并未如此实现。

``` zig
const Slot = struct {
    item: T align(std.atomic.cache_line),
    // XXX: 另一种可能的实现是，available设计为写入值为ticket >> capacity_log2。
    // 消费者需要将`consumer_cursor >> capacity_log2`与available比较决定是否允许消费。
    // 这种实现可能对内存有更极致的压缩。在某些边缘场景，可以避免Slot浪费一个缓存行的大小。
    // 但考虑到绝大多数超过32字节的结构体的对齐往往是`usize`，
    // 而Sequence的大小大多也是`usize`，因此这么做能确实生效的情景存疑。而移位的开销稳定存在。
    available: std.atomic.Value(Sequence),
};
```

## 等待机制设计

最后，我们讨论不属于mpsc本体，但是却极大影响mpsc设计的问题：边缘情景的等待机制。当队列空/满导致消费者/生产者必须等待ringbuffer资源时，等待方案大体上为以下三种或它们的组合：自旋等待、异步执行、挂起等待通知。

自旋等待实现简单，追求极致低延迟，但牺牲了cpu利用率与吞吐量。异步执行的复杂性总体上而言与mpsc的设计无关，作为最高效的方案，他应当被优先考虑，但是当各线程没有其他可异步执行的内容时，Blocking with Notification将是最终的方案。此等待机制的实现本身也与mpsc相关度最高，因此等待机制设计将主要讨论挂起等待通知机制的实现。

虽然等待与通知机制不可避免涉及锁，但是，我们仍然遵循“尽可能不进入锁状态”的原则。在此基础上设计的进入等待机制需要一些变化。

此外，另一个遵循的原则是“我们不登记追踪各个生产者的状态，允许任意生产者在执行完生产后不再生产，也允许随时加入任意生产者”。这个原则也对等待机制产生了限制。

### 消费者因队列空阻塞，生产者唤醒

生产者唤醒消费者的案例是一个基础问题：由于消费者只有一个，不存在竞争，因此生产者在需要唤醒消费者时总是发送单播信号即可。但是，由于发送唤醒信号前必定要加锁，因此生产者自然不应当总是在生产完毕后发送单播信号：这就违背了尽可能不使用锁的原则。因此，生产者仍需要一个判定是否有发送信号必要的原子量作为依据。

#### 生产者判定是否发送唤醒信号的依据

一个直觉可能是消费者控制一个`bool`标记自己是否陷入等待。但实际上，这种标记不是优解。

我们首先需要明确一点：当消费者陷入阻塞的时候，并非所有生产者在生产完毕时都有必要唤醒消费者。多个生产者之间的生产顺序可能是乱序的，如果消费者在请求65序列号而阻塞时，有可能正在生产65序列号的生产者尚未生产完毕，此时正在生产66、67序列号的生产者即使生产完毕了，唤醒消费者也是毫无意义的，消费者依然会因为65序列号未生产完毕而阻塞。

因此，消费者应当标记的是自己正在等待的序列号，而非仅仅状态。这一标记方案除了本身的正确性以外，相较于`bool`标记本身就有固有的优势：消费者只需要在陷入等待时标记一次，而不需要在退出等待后更新它。

消费者另一个需要被唤醒的时机是所有任务全部被生产完毕时。但是，考虑到生产者的动态特性，实际上没有任何一个生产者有权判定自己是“最后一个生产者”，即使采用引用计数，短暂的引用计数为0并不意味着未来不可能产生新的生产者。因此，所有生产的结束应当由mpsc队列外部显式指定。

``` zig
const ConsumerSyncBlock = struct {
    // 消费者进入等待状态时，它被设置为消费者的`consume_cursor_to_claim`
    // 这是考虑到`publishProduced`可以乱序生产，并不是所有生产都应该唤醒消费者，只有消费者确实正在等待的那个ticket的生产才应当唤醒消费者。
    // 当消费者从等待状态恢复，压根不需要重置此量，因为每个ticket只会被生产者生产一次，下一次生产者再生产，就不是这个ticket了。
    // 这个值初始化为Sequence的最大值。如果运行了50年，消费者从未阻塞，生产者撞到了Sequence最大值怎么办？
    // 答案是，让它撞，因为在此等坏情况下也不过是生产者发送了一个多余的signal，没有什么危害性。
    ticket_consumer_waiting_for: std.atomic.Value(Sequence) = .init(~@as(Sequence, 0)),
    cond: std.Thread.Condition = .{},
    mutex: std.Thread.Mutex = .{},
    done: bool = false,
};
```

#### 规避生产者错失的信号发送

生产者判定自己是否应当发送信号，仅仅依赖原子量，而不借助锁。这是否可能导致消费者错过信号？相当有可能。

假想一个时机，消费者请求消费失败，进入锁后，还没来得及通过原子量更新自己等待的序号，此时生产者恰好生产成功，并抢先在锁外校验序号，判定不需要发送信号，直接开始下一轮生产……

为了杜绝错失信号的问题，消费者必须在锁内设置完原子量以后，再进行一次冗余的消费申请，以防止生产者错过了原子量的设置。

但是，这又带来了新的内存序问题……

#### 用内存屏障或rmw操作表达`load(.release)`与`store(.acquire)`的意思

如果生产者者检查原子量的行为不幸早于消费者修改原子量，消费者必须依赖冗余的消费保证正确，而这一冗余消费申请要想有效，又要求消费者与生产者的生产与原子量设置的行为都必须是严格有序的：
**消费者申请消费失败——生产者生产完毕——生产者检查原子量——消费者修改原子量——消费者二次申请消费成功**

其中，生产者生产完毕的行为绝不可以被重排到生产者检查原子量之后，否则就会变成：
**_消费者申请消费失败——生产者检查原子量——消费者修改原子量——消费者二次申请消费失败——生产者生产完毕_**

消费者二次申请消费的行为也绝不可以被重排到消费者修改原子量之前，否则就会变成：
**_消费者申请消费失败——消费者二次申请消费失败——生产者生产完毕——生产者检查原子量——消费者修改原子量_**

生产者检查原子量是一个读行为。同时，要求它之前的生产行为绝不可以被重排到读原子量之后，这似乎要求采用`load(.release)`这么一种行为。

生产者修改原子量是一个写行为。同时，要求它之后的二次申请消费行为绝不可以被重排到修改原子量之前，这似乎要求采用`store(.acquire)`这么一种行为。

这两种行为都是不合法行为，因为对于一个纯粹读取内存的行为，它本质上无法对其他线程发布任何状态，因此也没有能力保障在它之前的代码与其他线程之间的行为顺序。同理，对于一个纯粹写入内存的行为，它没有从其他线程获取任何状态的能力，同样无法保障在它之后的代码与其他线程之间的行为顺序。

因此，为了解决此处的内存序，有两种方案，其一是利用底层的内存屏障，在生产完成与检查状态之间，修改状态与二次消费申请之间，添加显式的内存序屏蔽指令。

而另一种方案，是将纯粹的读与纯粹的写行为，修改为一个读-改-写操作，这样的操作因为同时涉及内存读与内存写，因此既有从其他线程同步状态的能力，又有向其他线程发布状态的能力。

``` zig
pub fn publishProducedUnsafe(self: *@This(), produce_ticket: ProduceTicket) void {
    self.mpsc_queue_ref.publishProducedUnsafe(produce_ticket);
    // [参见](https://github.com/ziglang/zig/pull/21585)
    // zig已经删除了`@fence`，因此，为了阻止实际的生产被重排到读取消费者等待票据之后，采用`fetchXor`逻辑，
    // 本质是`load(..., .release)`的Rmw操作版本，因为直接对`load`采用`.release`内存序是不被允许的。
    if (produce_ticket.v == self.consumer_sync.ticket_consumer_waiting_for.fetchXor(0, .release)) {
        self.consumer_sync.mutex.lock();
        // 在锁内没有再进行二次检查消费者等待票据，因为对应的防御措施在消费者端已经做了。
        // 由于没有二次检查，有概率产生错误的唤醒，但概率极低。
        self.consumer_sync.cond.signal();
        self.consumer_sync.mutex.unlock();
    }
}
pub fn claimConsume(self: *@This(), cache: *ConsumerLocal, on_wait: ?Pollable) !struct { ConsumeTicket, *T } {
    if (runtime_safety) {
        // 阻止过度申请consume行为导致死锁。
        std.debug.assert(cache.consume_cursor_to_claim -% cache.consume_cursor_to_release < self.mpsc_queue_ref.getCapacity());
    }
    return self.mpsc_queue_ref.claimConsume(cache) catch {
        ... // 尝试异步方案
        self.consumer_sync.mutex.lock();
        defer self.consumer_sync.mutex.unlock();
        // [参见](https://github.com/ziglang/zig/pull/21585)
        // zig已经删除了`@fence`，因此，为了阻止二次确认被被重排到设置消费者等待票据之前，采用`swap`逻辑，
        // 本质是`store(..., .acquire)`的Rmw操作版本，因为直接对`store`采用`.acquire`内存序是不被允许的。
        _ = self.consumer_sync.ticket_consumer_waiting_for.swap(cache.consume_cursor_to_claim, .acquire);
        // 确保不会错过唤醒。
        // 例如，如果在上面的`ticket_consumer_waiting_for`设置前，刚好生产者生产完毕同时进行了`ticket_consumer_waiting_for`校验。
        // 那么，此时如果直接进行等待，将会错过唤醒机会，永久地睡过去。再进行一次claimConsume进行检查才是安全的。
        // 此处的检查可能导致生产端发送一次冗余的信号，但没什么危害。
        const ticket, const item_ref = self.mpsc_queue_ref.claimConsume(cache) catch blk: {
            // 由于存在虚假唤醒的可能（无可避免的50年一遇虚假信号，以及生产端自身未做二次校验带来的虚假唤醒可能），此次需要用`while`保证。
            while (!self.consumer_sync.done) {
                self.consumer_sync.cond.wait(&self.consumer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimConsume(cache) catch continue;
            } else return error.MpscChannelAllProducersDone;
        };
        return .{ ticket, item_ref };
    };
}
```

### 生产者因队列满阻塞，消费者唤醒

生产者的阻塞之间存在竞争，看起来要更加复杂一些。但是实际上，在生产者阻塞时，因为可以直接使用锁，因此逻辑并不特别复杂。而由于消费者只有一个，因此实际上也只需要单播：如果存在任意一个生产者阻塞，说明队列当前已满——而消费者每次消费时如果发现队列阻塞，无论如何也只能解救一个生产者，因此每消费一个就单播唤醒一个生产者即可。而生产者错过唤醒的问题，按照消费者阻塞时的方法原样处理即可。

多个生产者指示存在等待的方式也很简单：基于`fetch_add`与`fetch_sub`增减正在等待的生产者数目，因此，只要正在等待的数目非0，消费者即可确定自己是否应当唤醒一个生产者。

所以，生产者的阻塞没有新的问题了吗？如果生产者每次仅申请生产一个产品，那么的确没有了。但是，如果生产者指定必须一次性批量生产呢？

#### 指定批量申请的生产者

我们考虑这么一种生产者：它一次申请生产N个产品，而且，假若当前的队列剩余空位不足N个，就陷入阻塞。尽管我们曾经指出，mpsc的设计应该鼓励大对象的单个生产，而非批次生产。但是，我们无法阻止这种生产者本身的存在，那么要应对一个要求批次获取的生产者，应该如何安全实现呢？

实际上，如果需要满足“不登记生产者”的条件，消费者没有能力确定是哪个生产者申请多大的批次，因此无法指定唤醒满足条件的生产者。退而求其次的方案只能是——广播。这注定带来惊群效应。

对于指定批量申请的生产者，如果仅仅考虑它的存在，就将所有唤醒行为设计为广播，代价无疑太高了。最好能够将我们鼓励的单元素申请生产的等待行为与多元素申请等待隔离开，分为两个条件量。

而即使存在批量生产者，也不应该总是在有此类生产者等待的情况下广播唤醒它们——至少应当仅在当前的剩余空位满足至少一个此类生产者的所需数量，再唤醒，换言之，我们需要知道批量生产者的最小所需空位。这个需求不难实现，只需要设置一个公共值让所有批量生产者在陷入等待时自行竞标就行。消费者会在广播唤醒所有批量生产者时重置竞标值，令所有批量生产者惊醒后再次陷入等待时重新竞标。

``` zig
const ProducerSyncBlock = struct {
    // `num_producer_waiting`是普通生产等待与强制批量生产等待之和。一旦存在强制批量生产，必须为broadcast而非signal。
    num_producer_waiting: std.atomic.Value(usize) = .init(0),
    // 批量生产者每当唤醒后陷入等待时重新竞标此最小值。
    smallest_batch_size: usize = ~@as(usize, 0),
    vacancy_avail_cond: std.Thread.Condition = .{},
    vacancy_sufficient_cond: std.Thread.Condition = .{},
    mutex: std.Thread.Mutex = .{},
};
```

在最大的吞吐量驱动的唤醒策略下，我们应当优先满足对批次生产需求小的生产者，最后满足需求大的生产者。这可能会导致大需求的生产者长时间得不到满足——如果要实现先进先出的唤醒策略，那就是截然不同的另一种模式了，这种策略需要额外维护一个先进先出队列，在此不多做讨论。

一个问题是，如果我们优先满足单次生产者，这是否意味着，只要存在单次生产者，就没有必要检查批量生产者的唤醒条件？

事实也并非如此，这是因为当我们发送信号时，实际上并没有办法保证信号抢占锁的速度最快。

考虑这么一个极端情况：目前，单次生产的条件量下有1个生产者在阻塞，批次生产的条件量下也有一个生产者在为批量生产2个元素而阻塞。消费者成功消费后产生一个空位，我们假设这是一个只要判定存在单次生产者就不会检查批量生产者唤醒条件的消费者。现在，消费者向单次生产者发送了一个信号。然而，消费者的消费下一个产品的速度比信号发送抵达生产者还要快，于是消费者抢先获得了下一个锁。此时，消费者注意到仍然存在1个单次生产者，因此依旧只对单次生产者发送单播。同理地，消费者因为消费速度超出了信号发送速度不断地优先抢占所，现在队列中的空位已经很多了，然而因为单次生产者始终存在，因此消费者无法向多次生产者发送广播。最后，消费者停了下来，单次生产者得以继续生产，而多次生产者永久错失了唤醒广播。

因此，不论当前是否存在单次生产者，只要存在多次生产者，消费者都需要检查是否满足唤醒生产者最小批次的条件，确保不会有广播错失。

``` zig
pub fn claimProduce(self: *@This(), cache: *ProducerLocal, on_wait: ?Pollable) struct { ProduceTicket, *T } {
    if (runtime_safety) {
        // 对于mpsc_channel而言，任何已申请而未发布的生产都有可能导致死锁。
        std.debug.assert(cache.unpublished_produce == 0);
    }
    return self.mpsc_queue_ref.claimProduce(cache) catch {
        ... // 尝试异步方案
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        _ = self.producer_sync.num_producer_waiting.fetchAdd(1, .acquire);
        defer _ = self.producer_sync.num_producer_waiting.fetchSub(1, .release);
        const ticket, const item_ref = self.mpsc_queue_ref.claimProduce(cache) catch blk: {
            while (true) {
                self.producer_sync.vacancy_avail_cond.wait(&self.producer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimProduce(cache) catch continue;
            }
        };
        return .{ ticket, item_ref };
    };
}
pub fn claimProduceMultipleExact(self: *@This(), count: usize, cache: *ProducerLocal, on_wait: ?Pollable) ProduceTickets {
    if (runtime_safety) {
        // 对于mpsc_channel而言，任何已申请而未发布的生产都有可能导致死锁。
        std.debug.assert(cache.unpublished_produce == 0);
        // 请求超过capacity数量必然导致死锁。此外，请求数量为1也是浪费性能的，应该禁止。
        std.debug.assert(count <= self.mpsc_queue_ref.getCapacity() and count > 1);
    }
    return self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch {
        ... // 尝试异步方案
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        _ = self.producer_sync.num_producer_waiting.fetchAdd(1, .acquire);
        defer _ = self.producer_sync.num_producer_waiting.fetchSub(1, .release);
        const tickets = self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch blk: {
            while (true) {
                if (count < self.producer_sync.smallest_batch_size) self.producer_sync.smallest_batch_size = count;
                self.producer_sync.vacancy_sufficient_cond.wait(&self.producer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch continue;
            }
        };
        return tickets;
    };
}
pub fn releaseConsumedUnsafe(self: *@This(), consume_ticket: ConsumeTicket) void {
    self.mpsc_queue_ref.releaseConsumedUnsafe(consume_ticket);
    // [参见](https://github.com/ziglang/zig/pull/21585)
    // zig已经删除了`@fence`，因此，为了阻止实际的生产被重排到读取消费者等待票据之后，采用`fetchXor`逻辑，
    // 本质是`load(..., .release)`的Rmw操作版本，因为直接对`load`采用`.release`内存序是不被允许的。
    if (self.producer_sync.num_producer_waiting.fetchXor(0, .release) != 0) {
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        // 总是在非批量生产的等待队列发送一个信号。
        // 我们的mpsc channel鼓励使用仅单次生产而非强制批量生产，因此不会为判定是否存在单次生产进行更多状态保存与比较。
        self.producer_sync.vacancy_avail_cond.signal();
        if (self.producer_sync.smallest_batch_size != ~@as(usize, 0)) {
            // 如果存在批量生产，且当前的空闲空间已经允许批量生产的最小值，对批量生产队列广播唤醒，然后重新竞标批量最小值。
            if (self.producer_sync.smallest_batch_size <= self.mpsc_queue_ref.probeProduceVacancyForConsumer(consume_ticket.v +% 1)) {
                self.producer_sync.vacancy_sufficient_cond.broadcast();
                self.producer_sync.smallest_batch_size = ~@as(usize, 0);
            }
        }
    }
}
```

## 实现细节

实现mpsc的关键思路已经基本在此阐述。基于此思路实现的mpsc源码实现细节可在本仓库参考。

在vscode安装`Zig Language`插件，选择0.15.2版本后，使用`zig build test`可以测试结果。
