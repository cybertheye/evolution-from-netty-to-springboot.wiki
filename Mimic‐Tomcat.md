
# Tomcat模拟篇

## 实现MimicTomcat作为服务器的功能

先把网络功能调通，基于Netty把骨架搭起来

### 基于Netty搭建服务端

服务端的模版 ,一般这部分都是套路，都一样的

```java
private void run(){  
    NioEventLoopGroup bossGroup = new NioEventLoopGroup();  
    NioEventLoopGroup workerGroup = new NioEventLoopGroup();  
  
    try{  
        ServerBootstrap serverBootstrap = new ServerBootstrap();  
        serverBootstrap  
                .group(bossGroup,workerGroup)  
                .channel(NioServerSocketChannel.class)  
                .option(ChannelOption.SO_BACKLOG, 128)  
                .childOption(ChannelOption.SO_KEEPALIVE, true)  
                .childHandler(new ChannelInitializer<SocketChannel>() {  
                    @Override  
                    protected void initChannel(SocketChannel socketChannel) throws Exception {  
                        ChannelPipeline pipeline = socketChannel.pipeline();  
                        //去add ChannelHandler
                        //pipeline.addLast(new HttpServerCodec());  
                    }  
                });  
        ChannelFuture cf = serverBootstrap.bind(PORT).sync();  
  
        cf.channel().closeFuture().sync();  
    } catch (InterruptedException e) {  
        throw new RuntimeException(e);  
    }finally {  
        bossGroup.shutdownGracefully();  
        workerGroup.shutdownGracefully();  
    }  
}
```


然后 添加一个 `ChannelHandler` 去 处理信息，

这里在 `read` 方法里面直接打印这个 `msg`
```java
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {   
            HttpRequest request = (HttpRequest) msg;  
            System.out.println(request.uri());  
    }
```
然后在浏览器端


![](https://s2.loli.net/2023/11/05/NPjLbidYrAEqs8k.png)

访问，看看能不能打印出来

结果是抱错
```
io.netty.buffer.PooledUnsafeDirectByteBuf cannot be cast to io.netty.handler.codec.http.HttpRequest
```

这一看就是编码问题，不能强转类型

**因为这里的 `msg` 是 `Netty` 提供过来的，而如果没有做任何处理的话，他是一个 `ByteBuf` ，就是一个字节数据的包装。**
### 添加对于HTTP协议的支持

#### HttpServerCodec

`HttpServerCodec` 是 `Netty` 自带的对 `Channel` 中信息 处理的一个编码器，因为我们是通过 `http协议` 给 `Netty` 服务端 发送数据，所以要通过 `HTTP协议` 来进行数据的解码

```java
 @Override  
protected void initChannel(SocketChannel socketChannel) throws Exception {  
	ChannelPipeline pipeline = socketChannel.pipeline();  
	//去add ChannelHandler
	pipeline.addLast(new HttpServerCodec());  
}  
```


但是 这时候 你会发现 运行又报错：
```
io.netty.handler.codec.http.LastHttpContent$1 cannot be cast to io.netty.handler.codec.http.HttpRequest
```

LastHttpContent 出现在这里，**其实是因为，一个Http请求内容会分成多个段，**
所以这里名字叫 LastHttpContent

同样的道理
这里为什么会两个都打印呢？
```java
@Override  
public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
  
    if(msg instanceof HttpRequest) {  
        HttpRequest request = (HttpRequest) msg;  
        System.out.println(request.uri());  
    }else {  
        System.out.println("not http!");  
    }  
}  
  
```

其实就是一个Http 请求，在netty里面分成多个部分，然后都被这个read方法处理，但是有些 LastHttpContent 是 一部分，所以它打印了 not http，

#### HttpObjectAggregator
解决方法
```java
 @Override  
protected void initChannel(SocketChannel socketChannel) throws Exception {  
	ChannelPipeline pipeline = socketChannel.pipeline();  
	//去add ChannelHandler
	pipeline.addLast(new HttpServerCodec()); 
	pipeline.addLast(new HttpObjectAggregator(65536)); 
}  
```

> 类是 Netty 中用于聚合HTTP请求和响应的处理器，它可以将HTTP请求和响应的多个部分聚合成一个完整的HTTP请求或响应。在Netty中，HTTP请求和响应通常是由多个部分组成的，例如HTTP请求的头部信息、请求体、文件上传等等。  `HttpObjectAggregator` 类可以将这些部分聚合成一个完整的HTTP请求或响应，方便我们进行处理。在使用 `HttpObjectAggregator` 类时，我们需要指定聚合的最大长度，如果聚合的长度超过了指定的最大长度，将会抛出异常。

然后可以正常打印出来了

![](https://s2.loli.net/2023/11/05/Ug3P2Vk6q4N9Qrn.png)

至此，我们将网络调通。
### 定义我们自己的MTRequest和MTResponse

#### 使用CGLib实现MTRequest

#### 实现MTResponse的write方法

### 调试:能正确解析请求和响应请求

#### 测试获取请求路径

#### 测试能返回响应内容

## 实现Servlet功能

先考虑最简模型

![](https://s2.loli.net/2023/11/05/4BcJDA5FlhLrRiI.png)




### 统一Servlet行为

#### 定义一个接口Servlet

#### 定义一个抽象类MimicServlet

### 实现管理所有的Servlet

#### 定义一个ServletMananger接口

#### 引入Singleton单例模式实现ServletManagerImpl类

#### 引入Factory工厂模式创建ServletManagerImpl类

### 初始化用户定义的Servlet

#### 定义@WebServlet注解

#### 定义@WebMimicTomcatScanPackage注解

#### 初始化的时机以及利用反射去创建实例

### 分发用户请求

#### 引入Strategy策略模式表示分发算法

#### 实现一个自定义的分发算法

### 测试Servlet模块功能

## 实现Filter功能

### 统一Filter的行为

### 实现管理用户定义的Filter

#### 定义@WebFilter注解

#### 定义ComponentScanner接口

#### 重写ServletManagerImpl类并剥离扫描功能

#### 定义FilterManager接口

### 实现Filter的链式调用

#### 引入Chain of Responsibility责任链模式

#### Filter的匹配算法

#### 引入Builder建造者模式去创建责任链

#### 触发责任链的时机

for testing

### 测试Filter模块功能

## 实现Listener功能

### 统一Listener的行为

#### 定义三类六种Listener

#### 定义Listener对应的Event事件

### 管理用户定义的Listener

#### 定义@WebListener注解

#### 重写ComponentProvider接口使其支持Listener

### 实现Web Context Listener功能

#### 实现ServletContext接口以及ApplicationContext实现类

#### 引入观察者模式实现Listener功能

#### 实现ServletContextListener功能

##### 初始化时机

#### 实现ServletContextAttributeListener功能

##### 属性添加时机

### 实现Session Listener功能

#### 实现Session接口以及MTSession实现类

##### 设置cookie

##### 定时任务去检测Session是否过期

#### 实现HttpSessionListener功能

##### Session的创建时机和销毁时机

#### 实现HttpSessionAttributeListener功能

### 实现Request Listener功能

#### 实现ServletRequestListener功能

##### Netty中添加一个Handler来表示初始化时机

#### 实现ServletRequestAttributeListener功能

##### 重写MTRequest以支持属性的添加

##### 此时反射在这里的副作用

### 测试Listener模块功能

#### Web Context Listener的测试

#### Session Listener的测试

#### Request Listener的测试