


# 实现MimicTomcat作为服务器的功能

先把网络功能调通，基于Netty把骨架搭起来

## 基于Netty搭建服务端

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

```java
//... serverBootstrap
@Override  
protected void initChannel(SocketChannel ch) throws Exception {  
    ChannelPipeline pipeline = ch.pipeline();  
    pipeline.addLast(new HttpServerCodec());  
    pipeline.addLast(new HttpObjectAggregator(65536));   
    pipeline.addLast(new DefaultMimicTomcatChannelHandler(scanner,servletContext));  
  
}
//...
```

```java
public class DefaultMimicTomcatChannelHandler extends ChannelInboundHandlerAdapter {
//...
}
```

这里在 重写的`read` 方法里面直接打印这个 `msg`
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
## 添加对于HTTP协议的支持

### HttpServerCodec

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

### HttpObjectAggregator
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

至此，我们能接受请求信息，单向调通，

然后我们要能写回。

因为前面我们通过 `HTTP解码和内容聚合` ，所以在 `pipeline` 中 传到  `DefaultMimicTomcatChannelHandler` 中 这个 `msg` 的类型是一个 `HttpRequest` ，这是 `Netty` 里面的一个接口

但是这时候
```java
@Override  
public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
    HttpRequest request = (HttpRequest) msg;  
    System.out.println(request.uri());  
    ctx.writeAndFlush("hello world");  
}
```

**尝试返回一些信息，这时候客户端其实是接受不到数据的，**

因为我们在pipeline里面加了 `HTTPServerCodec`
而他是实现了`ChannelInBundle`和`ChannelOutBundle`的
也就是入站和出站，都会走一遍这个对http的编码和解码

而我们这个 `ctx.writeAndFlush("hello world");  ` 返回写入的 `hello world` 他不是 `HTTP格式`

所以我们没有设置正确的Http响应格式的话，客户端就接受不到信息

## 定义我们自己的MTRequest和MTResponse
MT 是 Mimic-Tomcat的简写

定义一下 `MTResponse` 的接口
暂时只定义一个 write 方法，用于写回给前端数据
```java
public interface MTResponse {  
    void write(String content);   
}
```
为了对仗，也定义一个 `MTRequest`
```java
public interface MTRequest extends HttpRequest {  

}
```

这里的 MTRequest 暂时什么都不用，继承了 `Netty` 中的 `HttpRequest` 接口

### 实现MTResponse的write方法

Response 的功能其实就是写回信息
**这里就是涉及到响应体的构建**
**目的就是将 我们返回给前端的信息，构造成一个 Http响应体**

在Netty里有提供
`DefaultHttpResponse` 和 `DefaultFullHttpResponse`
前者只有响应头，后者有响应体

在HTTP响应中，有些情况下可能不需要设置响应体。例如，如果客户端发送的是一个HTTP HEAD请求，服务器可以返回一个没有响应体的HTTP响应，只包含头部信息。又例如，如果客户端发送的是一个HTTP DELETE请求，服务器可以返回一个没有响应体的HTTP响应，表示删除成功

但一般就用`DefaultFullHttpResponse`就可以了，不用记，

**逻辑上知道要干什么**
**另外有响应体的话，必须要指定的两个信息
必须要设置的响应头是Content-Type和Content-Length。**

Content-Type头部信息用于指定HTTP响应的MIME类型，例如text/plain、text/html、application/json等等。

Content-Length头部信息用于指定HTTP响应的内容长度，以字节为单位。如果不设置Content-Length头部信息，客户端可能无法正确解析HTTP响应。

```java
public class HttpMTResponse{  
	// 实际传输的话，还是通道去传输信息的
    private ChannelHandlerContext ctx;  
  
    public HttpMTResponse(ChannelHandlerContext ctx) {  
        this.ctx = ctx;  
    }  
  
    public void write(String content)  {  
        DefaultFullHttpResponse response =  
                new DefaultFullHttpResponse(  
                        HttpVersion.HTTP_1_1,  
                        HttpResponseStatus.OK,  
                        Unpooled.copiedBuffer(contents.toString().getBytes("UTF-8"))  
                );  
  
        HttpHeaders headers = response.headers();  
        headers.set(HttpHeaderNames.CONTENT_TYPE,"text/plain;charset=utf-8");  
		headers.set(HttpHeaderNames.CONTENT_LENGTH,response.content()
			                                               .readableBytes());  
  
        ctx.writeAndFlush(response);  
    }  
}
```


先测试一下，

```java
@Override  
public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
    HttpRequest request = (HttpRequest) msg;  
    System.out.println(request.uri());  
    //ctx.writeAndFlush("hello world");  
	HttpMTResponse response = new HttpMTResponse(ctx);
	response.write("hello world")
}
```

可以
![](https://s2.loli.net/2023/11/05/Fu8hMOiC2Zl1bU5.png)

**至此，网络双向调通。**
### 使用CGLib实现MTRequest

虽然 `Netty` 提供了 `HttpRequest`接口，但是 `Netty` 当中的这个接口实现类是 `HttpObjectAggregator$AggregatedFullHttpRequest` 是私有的，我们拿不到，
而这个 对象我们是可以获取的， 就是  `channelRead`中的 `(HttpRequest) msg` ，
所以可以通过 包装一下，
然后将 `MTRequest` 实现类 `HttpMTRequest` 实现的方法转调给 `(HttpRequest) msg`

```java
public class HttpMTRequest implements MTRequest{  
	private HttpRequest httpRequest;
    @Override  
    public HttpMethod getMethod() {  
        return httpRequest.getMethod();  
    }  
  
    @Override  
    public HttpMethod method() {  
        return httpRequest.method;  
    }  
  
//...
}
  
```

但是这样要写好多。。。懒得写，所以想到一个代理模式

```java
public class HttpRequestProxy {  
  
    private HttpRequest httpRequest;  

    HttpRequestProxy(HttpRequest httpRequest) {  
        this.httpRequest = httpRequest;  
    }  
  
    public HttpMTRequest createRequest() {  
        Enhancer enhancer = new Enhancer();  
        enhancer.setSuperclass(HttpMTRequest.class);  
        enhancer.setInterfaces(new Class[]{MTRequest.class});  
        enhancer.setCallback(new MethodInterceptor() {  
            @Override  
            public Object intercept(Object obj, Method method, Object[] args, MethodProxy proxy) throws Throwable {  
		        //转调 httpRequest相应的方法
		         Method method0 = httpRequest.getClass().getMethod(method.getName(),method.getParameterTypes());
		         Object result = method0.invoke(httpRequest,args);
		         return result;
        });  
  
        return (HttpMTRequest) enhancer.create();  
    }  
}
```

因为 每来一个请求，这个 `httpRequest` 都是不一样的，所以这里其实 这个 `Proxy` 也不是单例的，
也就是说，每来一个请求，都要生成一个 `HttpRequestProxy`

因此，再写一个 工厂模式 去创造对象



# 实现Servlet功能

因为上面我们已经可以拿到 `request.uri()` 了，也就是 `/a/b?x=1`这种，所以接下来，我们就是要考虑
怎么去处理这个消息数据。

首先，考虑最简模型

我们知道 最后这个  `/a/b?x=1` 信息是由一个 `Servlet` 来处理，那么这里就需要一个角色来管理所有的 `Servlet` ， 让这个 `ServletMananger` 来管理，维护，并决定调用 哪个 `Servlet`

简单的图示

![](https://s2.loli.net/2023/11/05/4BcJDA5FlhLrRiI.png)

## 统一Servlet行为

### 定义一个接口Servlet

```java
public interface Servlet {  
    public void service(MTRequest req, MTResponse response) throws UnsupportedEncodingException;  
}
```

### 定义一个抽象类MimicServlet

```java
public abstract class MimicServlet implements Servlet{  
    @Override  
    public void service(MTRequest req, MTResponse response) throws UnsupportedEncodingException {  
        //  
        String method = req.method().name();  
        if("GET".equals(method)){  
            doGet(req,response);  
        } else if ("POST".equals(method)) {  
            doPost(req,response);  
        }  
  
    }  
  
    protected abstract void doPost(MTRequest req, MTResponse response);  
  
    protected abstract void doGet(MTRequest req, MTResponse response) throws UnsupportedEncodingException;  
}
```

这个抽象类实现了 service 方法，这里定义了一层逻辑，就是将方法分类转调
这里暂时留了两个 钩子方法 get和post ，供子类继承去实现。

## 实现管理所有的Servlet

### 定义一个ServletMananger接口



### 引入Singleton单例模式实现ServletManagerImpl类

### 引入Factory工厂模式创建ServletManagerImpl类

## 初始化用户定义的Servlet

### 定义@WebServlet注解

### 定义@WebMimicTomcatScanPackage注解

### 初始化的时机以及利用反射去创建实例

## 分发用户请求

### 引入Strategy策略模式表示分发算法

### 实现一个自定义的分发算法

## 测试Servlet模块功能

# 实现Filter功能

## 统一Filter的行为

## 实现管理用户定义的Filter

### 定义@WebFilter注解

### 定义ComponentScanner接口

### 重写ServletManagerImpl类并剥离扫描功能

### 定义FilterManager接口

## 实现Filter的链式调用

### 引入Chain of Responsibility责任链模式

### Filter的匹配算法

### 引入Builder建造者模式去创建责任链

### 触发责任链的时机

for testing

## 测试Filter模块功能

# 实现Listener功能

## 统一Listener的行为

### 定义三类六种Listener

### 定义Listener对应的Event事件

## 管理用户定义的Listener

### 定义@WebListener注解

### 重写ComponentProvider接口使其支持Listener

## 实现Web Context Listener功能

### 实现ServletContext接口以及ApplicationContext实现类

### 引入观察者模式实现Listener功能

### 实现ServletContextListener功能

#### 初始化时机

### 实现ServletContextAttributeListener功能

#### 属性添加时机

## 实现Session Listener功能

### 实现Session接口以及MTSession实现类

#### 设置cookie

#### 定时任务去检测Session是否过期

### 实现HttpSessionListener功能

#### Session的创建时机和销毁时机

### 实现HttpSessionAttributeListener功能

## 实现Request Listener功能

### 实现ServletRequestListener功能

#### Netty中添加一个Handler来表示初始化时机

### 实现ServletRequestAttributeListener功能

#### 重写MTRequest以支持属性的添加

#### 此时反射在这里的副作用

## 测试Listener模块功能

### Web Context Listener的测试

### Session Listener的测试

### Request Listener的测试