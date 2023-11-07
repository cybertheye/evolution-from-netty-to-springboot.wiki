


# 实现MimicTomcat作为服务器的功能

先把网络功能调通，基于Netty把骨架搭起来

## 基于Netty搭建服务端

建立一个类 `MimicTomcatServer`

服务端的模版 ,一般这部分都是套路，都一样的

```java
public class MimicTomcatServer{
	private int port;

	public MimicTomcatServer(int port){
		this.port = port;
	}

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

建立一个 `http` 包，我的理解，一个包其实代表一个模块，
而一个模块，也应该满足，封装的特性，也就是这个模块向外提供的应该是一个接口（或者外观模式）
通过这个接口来利用这个模块提供的功能。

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

---

**为了使浏览器支持中文，**
`headers.set(HttpHeaderNames.CONTENT_TYPE,"text/plain;charset=utf-8");`  
这里需要 `charset=utf-8`

---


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
	//用工厂 去生成实例对象，所以这个访问权限限制为 包权限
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
		         method0.setAccessible(true);
		         Object result = method0.invoke(httpRequest,args);
		         return result;
        });  
  
        return (HttpMTRequest) enhancer.create();  
    }  
}
```

因为 每来一个请求，这个 `httpRequest` 都是不一样的，所以这里其实 这个 `Proxy` 也不是单例的，
也就是说，每来一个请求，都要生成一个 `HttpRequestProxy`

因此，再写一个 `简单工厂模式` 去创造对象

这里的 `HttpRequestProxyFactory` 不需要实例化，所以将 构造函数私有化

```java
public class HttpRequestProxyFactory {  
    private HttpRequestProxyFactory(){}  
  
  
    public static HttpRequestProxy createProxy(HttpRequest request){  
        return new HttpRequestProxy(request);  
    }  
}
```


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

那 其他人在使用我们这个框架 的时候，只要继承这个 `MimicServlet` ，然后重写 `doPost`, `doGet` 方法就可以了

```java
public class FirstServlet extends MimicServlet {  
  
    @Override  
    protected void doPost(MTRequest req, MTResponse response) {  
  
    }  
  
    @Override  
    protected void doGet(MTRequest req, MTResponse response) throws UnsupportedEncodingException {  
        response.writeAndFlush("inside /hello/*");  
    }  
}
```


### 定义两个默认的 Servlet

```java
public class DefaultMimicServlet extends MimicServlet{  
  
    @Override  
    public void doGet(HttpMTRequest request, HttpMTResponse response) throws Exception {  
        response.write("this default servlet. it means servlet path resolving is in trouble if you get this");  
    }  
  
    @Override  
    public void doPost(HttpMTRequest request, HttpMTResponse response) throws Exception {  
        this.doGet(request,response);  
    }  
}
```

```java
public class ErrorMimicServlet extends MimicServlet{  
    @Override  
    public void doGet(HttpMTRequest request, HttpMTResponse response) throws Exception {  
        response.write("Errro");  
    }  
  
    @Override  
    public void doPost(HttpMTRequest request, HttpMTResponse response) throws Exception {  
        response.write("Errro");  
    }  
}
```
## 初始化用户定义的Servlet

接下来我们需要 实现 `ServletManager` 这个角色，这个角色是去管理所有的 `Servlet`，类似 `Spring` 容器的角色，所以在这之前，**我们需要告诉它，要去 管理哪个路径下的，哪些 类**

那么通常在 `Tomcat` 开发中，一种方式是会通过 `xml` 配置信息来告诉 `Tomcat` 要管理哪些 `Servlet` 

```xml
<servlet>  
    <servlet-name>helloServlet</servlet-name>  
    <servlet-class>xyz.cybertheye.controller.HelloServlet</servlet-class>  
</servlet>  
<servlet-mapping>  
    <servlet-name>helloServlet</servlet-name>  
    <url-pattern>/hello/*</url-pattern>  
</servlet-mapping>
```

但还有一种方式是 通过注解 `@WebServlet` 

```java
@WebServlet(  
        urlPatterns = {"/init"},  
        loadOnStartup = 1,  
        initParams = {  
                @WebInitParam(name = "cy",value = "yeah")  
        }  
)  
public class CyeServlet extends HttpServlet {
```

这里我们模拟使用 `@WebServlet` 来标记一个类是一个 `Servlet` 已经对这个 `Servlet` 进行配置
### 定义`@WebServlet`注解

```java
@Retention(RetentionPolicy.RUNTIME)  
@Target(ElementType.TYPE)  
public @interface WebServlet {  
    String[] value() default "";  
}
```

这里先只定义一个 `value()` 属性，用来表示 Servlet 处理的路径 也就是xml配置中 `servlet-mapping`的作用。
### 定义`@WebMimicTomcatScanPackage`注解

在 `Tomcat` 中，它是怎么发现 `Servlet` 的呢？是它有一个固定的扫描路径
就是 `WEB-INF/classes`，把 编译好的 `java` 字节码文件，放在这个路径下面，同时这个路径下面也放着
`web.xml`（如果通过xml配置），`Tomcat` 会 去读取 xml 配置，将配置中申明的 `Servlet` 给实例化并建立映射管理起来。
![](https://s2.loli.net/2023/11/06/hrdQus3C4SgmFyY.png)

但是这里，我们模仿一下 `springboot` 的方式，用一个注解在启动 `Mimic-Tomcat` 的时候，指定路径

定义这个注解
```java
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface WebMimicTomcatScanPackage {
	// 扫描路径
    String[] value() default "";
}
```

**其实不管方式是怎么样的，目的就是知道 `Servlet类` 在哪**

```java
@WebMimicTomcatScanPackage  
public class StartUp {  
	//....
}
```

这里如果  `@WebMimicTomcatScanPackage` 没有值，那么就默认这个参数 `StartUp.class` ，的同级目录下面去扫描，`跟Springboot` 一样

![](https://s2.loli.net/2023/11/06/uMNYOB9GeqoxfEC.png)

比如这里就会去扫描 `project` 下面的所有文件

## 实现管理所有的Servlet

### 定义一个 `ServletMananger` 接口

这个 ServletManager接口是对外部模块提供的。

**因为后面涉及到 我们将前端发过来的请求交给哪个 `Servlet` ，所以我们需要知道有哪些 映射路径，以及获取 对应的 `Servlet`，那这些能力都是 `ServletManager` 这里提供的**


```java
public interface ServletManager {  
    /**  
     * 根据特定的 uri路径去获取对应的 Servlet  
     * @param uri  
     * @return  
     */    
     Servlet getSpecifedServlet(String uri);  
  
  
    /**  
     * 获取所有的 能处理的 映射路径  
     * @return  
     */    
     Set<String> getAllRequestUri();  
}
```

先暂时定义这些，后面用到再补充
### 引入Singleton单例模式实现 `ServletManagerImpl` 类 - 重要

`ServletManager`的实现类全局只有一个实例，这是无须多言的，所以这里使用一个单例模式

我是用 静态内部类的写法 （不要问我为什么，我就是拍脑袋写的）
```java
public class ServletManagerImpl implements ServletManager{  
    private ServletManagerImpl(){
	    preInit();
	    scan();
    }  
	private String[] scanPackages;
	
    private static class ServletManagerImplHolder{  
        static ServletManagerImpl instance = new ServletManagerImpl();  
    }  
    static ServletManager getInstance(String[] scanPackages){  
        ServletManagerImpl impl =  ServletManagerImplHolder.instance;
        impl.setScanPackages(scanPackages);  
        return impl;  
    }

	////////
	// servlet 映射关系
	private Map<String,Servlet> servletMapping;  
  
	private Map<String, Servlet> getServletMapping() {
		//懒加载  
	    if(servletMapping == null){  
	        servletMapping = new HashMap<>();  
	    }  
	    return servletMapping;  
	}
	
		 	
	private void preInit(){
		this.getServletMapping().put("default",new DefaultMimicServlet());  
		this.getServletMapping().put("error",new ErrorMimicServlet()); 
	}

	private void scan(){
		//遍历 scanPackages 路径，找到所有的Servlet
	}
}
```

---
Bug 记录
上面这样的写，有一个 🐞bug

![](https://s2.loli.net/2023/11/06/JtqQ9IW6HP1NEkn.png)

问题有点类似 死锁
```java
    private ServletManagerImpl(){
	    preInit();
	    scan();
    }  
	private String[] scanPackages;
	
    private static class ServletManagerImplHolder{  
        static ServletManagerImpl instance = new ServletManagerImpl();  
    }  
    static ServletManager getInstance(String[] scanPackages){  
        ServletManagerImpl impl =  ServletManagerImplHolder.instance;
        impl.setScanPackages(scanPackages);  
        return impl;  
    }
```

因为用了 静态内部类的 单例模式，这个单例是在执行到
`ServletManagerImpl impl =  ServletManagerImplHolder.instance;` 这句代码的时候生成，
这句代码会触发 `new ServletManagerImpl();  `
而这时候的构造函数是这么写的

```java
    private ServletManagerImpl(){
	    preInit();
	    scan();
    } 
```

**执行 `scan()` 方法 的时候 会用到 `scanPackages` ，而这个成员变量的赋值，此时还没有执行到！！！
所以会出现 空指针异常**

修改：
```java
    private ServletManagerImpl(){}
    //....  
    static ServletManager getInstance(String[] scanPackages){  
        ServletManagerImpl impl =  ServletManagerImplHolder.instance;
        impl.setScanPackages(scanPackages);  
        impl.preInit();
        impl.scan();
        return impl;  
    }
```

---

`scan` 方法的逻辑里面就需要将 扫描路径下面的所有 `Servlet` 实例化 并保存起来，
这里暂时没有引入 `loadOnStartup` 以及懒加载的概念，就是一开始就全弄好。

因为，如果懒加载的话，我们是必须需要一个地方，保存所有的 `Class` 对象，这一步骤，`放在后面和Filter`，`Listener` 一起

因为要反射，所以要获取 class名，思路是通过 `File` 文件获取路径下的文件名，然后看是不是 `Servlet`，如果是的话，那就实例化放入一个 `map` 中保存起来。

```java
private void scan() {
	//扫描所有这个路径下面的
	try {
		for (String packagePath : scanPackages) {
			//预处理
			String path = packagePath.replaceAll("\\.", "/");
			scanSinglePath(path, packagePath);
		}
	} catch (IOException e) {
		throw new RuntimeException(e);
	} catch (ClassNotFoundException e) {
		throw new RuntimeException(e);
	} catch (InstantiationException e) {
		throw new RuntimeException(e);
	} catch (IllegalAccessException e) {
		throw new RuntimeException(e);
	}
}

private void scanSinglePath(String path, String packagePath) throws IOException, ClassNotFoundException, InstantiationException, IllegalAccessException {  
    //如何扫描加载一个路径下的所有类  
    //path的样子是怎么样的，path从哪里来， @WebServlet（"xxx.xxx")  
    Enumeration<URL> systemResources = ClassLoader.getSystemResources(path);  
    while (systemResources.hasMoreElements()) {  
        URL url = systemResources.nextElement();  
        File file = new File(url.getFile());  
		//通过遍历 文件，获取文件名
        for (String fileName : file.list()) {  
            if (fileName.endsWith(".class")) {  
                String clazzName = packagePath + "." + fileName.replace(".class", "");  
                //反射去实例化
                Class<?> clazz = Class.forName(clazzName);  
                WebServlet webServletAnno = clazz.getAnnotation(WebServlet.class);  
                if (Servlet.class.isAssignableFrom(clazz) && webServletAnno != null) {  
                    for (String requestPath : webServletAnno.value()) {  
                        servletMapping.put(requestPath, (MimicServlet) clazz.newInstance());  
                    }  
                }  
            }  
        }  
    }  
}

```

---

说一下 java里面的类似这样的 `regex`

```java
public String replaceAll(String regex, String replacement)
```

但是注意的是，虽然这里面的`regex` 参数代表我们要写一个正则表达式，但是这并不意味着，就直接写一个正则表达式，
因为这是在java里面，这里要的是一个字符串，
而如果直接写一个正则表达式比如 `\w`
**在 Java 的字符串里,反斜杠"\”是一个转义字符,它可以用来表示一些特殊字符,比如:\n表示换行,\t表示制表符等。**
那这时候这个“正则表达式” 其实就失效了

所以为了不让转义，需要再加一个反斜杠，`\\w`

那么在解析的时候，`\\`解析成`\`,然后再`\w`，解析成正则表达式

`\\.`同理，`.`在正则表达式里面有特殊的含义，如果就想匹配 `.` 那么需要 `\.` ,而因为上面的道理，在java 字符串中要写 `\\.`

---


然后实现接口的两个方法

```java
    /**  
     * 根据特定的 uri路径去获取对应的 Servlet  
     * @param uri  
     * @return  
     */    
     Servlet getSpecifedServlet(String uri){
	     return servletMapping.get(uri);
     }  
  
  
    /**  
     * 获取所有的 能处理的 映射路径  
     * @return  
     */    
     Set<String> getAllRequestUri(){
	     return servletMapping.keySet();
     }  
```
### 修改 `MimicTomcatServer`类

那这个 `ServletManagerImpl` 是需要外界传入一个 扫描路径，这个扫描路径来自 `@WebMimicTomcatScanPackage` 这个注解的值

那么修改一下 `MimicTomcatServer` , 我们需要一个地方将启动类的信息传过来，

注意，因为 `WebMimicTomcatScanPackage` 注解的 `value()` 值类型是 `String[]`

```java
@Retention(RetentionPolicy.RUNTIME)  
@Target(ElementType.TYPE)  
public @interface WebMimicTomcatScanPackage {  
    // 扫描路径  
    String[] value() default "";  
}
```

**那么如果它没有写值的话 比如就一个 `@WebMimicTomcatScanPackage`
那么此时这个 `value()` 值 是 一个 String数组，但是只有一个长度，而且，`String[0]=""**`

```java
public class MimicTomcatServer{
	//...

	private ServletManager servletManager;

	public void start(Class<?> clazz){
		//....
		WebMimicTomcatScanPackage scanPackageAnno = clazz.getAnnotation(WebMimicTomcatScanPackage.class);
		String[] scanPackages = scanPackageAnno.value();
		if(scanPackages.length == 1 && scanPackages[0].equals("")){  
		    String clazzName = clazz.getName();  
		    //com.example.StartUp --> com.example
		    String packagePath = clazzName.substring(0, clazzName.lastIndexOf("."));  
		    scanPackages[0] = packagePath;  
		}
		// scanPackages用来实例化一个 ServletManager
		//...
	}
	//...
}
```
这样，在启动类的地方，给这个 `start` 方法传参就可以了
```java
@WebMimicTomcatScanPackage  
public class StartUp {  
    public static void main(String[] args) {  
        new MimicTomcatServer(9999).start(StartUp.class);  
    }  
}
```

### 引入Factory工厂模式创建 `ServletManagerImpl` 类

为了 对外隐蔽这个 `ServletManangerImpl` 类，我们用一个 工厂 去生成 这个 `ServletManangerImpl`
同时，如果有其他的 `ServletManager` 实现，可以在这个工厂里去做切换

```java
public class ServletManagerFactory {
    private ServletManagerFactory(){}
	//缓存一个实例
    private static ServletManager servletManager;
    public static ServletManager getInstance(String[] scanPackages){
        if(servletManager ==null){
            servletManager=ServletManagerImpl.getInstance(scanPackages);
        }
        return servletManager;
    }
}
```

### 初始化的时机以及利用反射去创建实例

![](https://s2.loli.net/2023/11/06/24lOzwdFhNmgp7Q.png)

## 分发用户请求

因为现在我们有了 `ServletManager`，那么我们接下来要做的就是去**实现将 请求路由给哪个 Servlet处理**

首先在哪里路由，在 `Netty` 的 `DefaultMimicTomcatChannelHandler` 中的 `channelRead`方法中

```java
@Override  
public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
    HttpRequest request = (HttpRequest) msg;  
    // ex /hello/a/b
    String uri = request.uri(); 
	
	//对uri进行路由
}
```


因为我们需要用到 `ServletManager`，所以可以通过构造函数赋值给 `DefaultMimicTomcatChannelHandler`

```java
public class DefaultMimicTomcatChannelHandler extends ChannelInboundHandlerAdapter {
	private ServletManager servletManager;
	public DefaultMimicTomcatChannelHandler(ServletManager servletManager){
		this.servletManager = servletManager;
	}
	//...
}
```

然后在 `MimicTomcatServer` 中的 `Netty` client中去传入

`pipeline.addLast(new DefaultMimicTomcatChannelHandler(servletManager);`


### 引入Strategy策略模式表示分发算法

这里是用一个策略模式，这样，切换分发算法，就比较方便
先定义一个接口
```java
public interface RouteStrategy {  
	//给定一个uri，返回一个处理这个uri的Servlet
    Servlet route(String uri);  
}
```

有了这个接口后，可以把主流程搭建起来了

```java
@Override  
public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
    HttpRequest request = (HttpRequest) msg;  
    // ex /hello/a/b
    String uri = request.uri(); 
	
	//对uri进行路由
	RouteStrategy routeStrategy = null; //先不要管这个实例
	Servlet servlet = routeStrategy.route(uri);

	//掉用service方法，最终调用到用户写的doGet/doPost方法
	servlet.service(new HttpMTRequestProxy(request).createProxy(), new HttpMTResponse(ctx));
}
```

### 实现一个自定义的分发算法


这里我实现的是一个最大匹配

比如 请求是 `/hello/a`

而目前 `Servlet` 的可以处理的有
```
/hello/a/b/*  
/hello/a/b     
/hello/a/*     
/hello/a     
/hello/*  
```

那么 匹配到 `/hello/a`

如果是 `/hello/a/c` 匹配到 `/hello/a/*`

如果都没有，那么用 `DefaultMimicServlet` 去处理

```java
public class RouteMaxMatchStrategy implements RouteStrategy {  
  
    private ServletManager servletManager;  
  
    public RouteMaxMatchStrategy(ServletManager servletManager) {  
        this.servletManager = servletManager;  
    }  
  
    /**  
     * 请求是：/hello/a     
     *     
     * 目前有  
     * /hello/a/b/*  
     * /hello/a/b     
     * /hello/a/*     
     * /hello/a     
     * /hello/*     
     * /*     
     * @param targetUri  
     * @return  
     */    @Override  
    public Servlet route(String targetUri) {  
          
        String matchUri=null;  
        Servlet target = null;  
  
        Set<String> allURI = servletManager.getAllRequestUri();  
  
        char[] chars = targetUri.toCharArray(); 
        //对比两次，先匹配 xxx/* ,然后再匹配 xxx，因为后者是精确匹配 
        for(int index = 0; index < chars.length;){  
		    
            String matcher = null;  
            if(chars[index] == '/'){  
                matcher = targetUri.substring(0, index+1) + "*";  
                if(allURI.contains(matcher)){  
                    matchUri = matcher;  
                }  
            }  
              
            index = tillNextSlash(index+1,chars);  
  
            matcher = targetUri.substring(0, index);  
              
            if(allURI.contains(matcher)){  
                matchUri = matcher;  
            }  
  
        }  
  
        if(matchUri==null){  
            target = servletManager.getSpecifedServlet("default");  
        }else{  
            target = servletManager.getSpecifedServlet(matchUri);  
        }  
        return target;  
    }  
  
    private int tillNextSlash(int i, char[] chars) {  
        for(;i<chars.length && Character.isAlphabetic(chars[i]) ; i++){}  
        return i;  
    }  
}
```

## 测试Servlet模块功能

在 test包下，编写 

```java
@WebServlet("/hello/a/b")  
public class FirstServlet extends MimicServlet {  
  
    @Override  
    protected void doPost(MTRequest req, MTResponse response) {  
    }  
    @Override  
    protected void doGet(MTRequest req, MTResponse response) throws UnsupportedEncodingException {  
        response.writeAndFlush("在这 /hello/a/b");  
    }  
}
```

同理，在多弄几个

![](https://s2.loli.net/2023/11/06/PLft1B2A7ynzcMF.png)

然后打断点查看 `ServletManager` 
![](https://s2.loli.net/2023/11/06/WdRihnucVZjHpFK.png)

可以看到都扫描到了。

![](https://s2.loli.net/2023/11/06/RD4LTWJONySs9l3.png)


## 目前的时序图

![](https://s2.loli.net/2023/11/06/DOcKdwo7mCWvbzG.png)


# 实现Filter功能

![](https://s2.loli.net/2023/11/06/eGWtLR9c1auVlUi.png)


todo 什么是Filter

## 统一Filter的行为

定义接口

```java
public interface Filter {  
    boolean doFilter(MTRequest request, MTResponse response) throws UnsupportedEncodingException;  
}
```

## 实现管理用户定义的Filter

### 定义@WebFilter注解

每个Filter 其实也有对应的 处理 uri 映射

```java
@Retention(RetentionPolicy.RUNTIME)  
@Target(ElementType.TYPE)  
public @interface WebFilter {  
    String[] value() default "";  
}
```

但是与 `Servlet` 的区别是

![](https://s2.loli.net/2023/11/06/N2Bn7fXMVFZHg15.png)
### 定义ComponentScanner接口

因为这时候要加入 `Filter` 了，跟扫描 `Servlet` 一样，后面增加的 `Listener` 也一样

![](https://s2.loli.net/2023/11/06/5NSyRC4p8TcsJ9E.png)

那么这时候，可以定义一个 `ComponentScanner接口` 来统一做扫描的事情，一次性把 `Servlet` `Filter` `Listener` 都解析出来，然后，后续 Servlet模块，Filter模块，Listener模块，再按需调用接口就行了

![](https://s2.loli.net/2023/11/06/ofHJgETzt1psrmv.png)


```java
public interface ComponentScanner {  
  
    /**  
     * 获取到所有的WebListener的类名  
     * @return  
     */    
     List<String> getWebListenerComponents();  
  
  
    /**  
     * 一对多  
     * 获取到所有的WebServlet的类名  
     * @return /* -> servletName  
     */    
     Map<String, String> getWebServletComponents();  
  
  
    /**  
     * 多对多  
     * 获取到所有的WebFilter的类名以及映射关系  
     * @return {/*,/a} ->  filterName  
     */    
     Map<String,Set<String>> getWebFilterComponents();  
  
}
```
### 重写`ServletManagerImpl`类并剥离扫描功能

因为有了 `ComponentScanner` 接口

那么 `ServletManagerImpl` 不需要 传入 `scanPackages`了，直接传入 一个 `ComponentScanner` 就可以了

```java
public class ServletManagerImpl implements ServletManager{  
    private ServletManagerImpl(){}  
  
    private ComponentScanner provider;  
  
    private static class ServletManagerImplHolder{  
        static ServletManagerImpl instance = new ServletManagerImpl();  
    }  
    static ServletManager getInstance(ComponentScanner provider){  
        ServletManagerImpl impl =  ServletManagerImplHolder.instance;  
        //impl.setScanPackages(scanPackages);  
        impl.setProvider(provider);  
        impl.preInit(); 
        //impl.scan(); 
        return impl;  
    }
```

然后 `scan()` 方法挪到 `ComponentScanner` 的实现类中

而因为 `uri 映射关系` 在这个 `ComponentScanner` 里面, `<uri,类名>` 
我们可以将 `ServletManagerImpl`中的 `servletMapping` 改为 保存的是`<类名,Servlet>` 
这样我们就可以加入懒加载功能，

```java
 /**  
 * clazzName - Servlet 
 * 
 */
 private Map<String,Servlet> servletMapping;
```

**具体思路就是 在 `public Servlet getSpecifedServlet(String uri)` 调用这个方法的时候，`说明这个Servlet` 被需要了，那么如果没有实例化，这时候去实例化**

```java
@Override  
public Servlet getSpecifedServlet(String uri) {  
    Map<String, String> webServletComponents = provider.getWebServletComponents(); 
    //通过 uri 获取 Servlet类名 
    String clazzName = webServletComponents.get(uri);  
    Servlet ret = null;  
    try {  
        if (!servletMapping.containsKey(clazzName)) {  
            Class<?> clazz = Class.forName(clazzName);  
            Servlet instance = (Servlet)clazz.newInstance();  

            servletMapping.put(clazzName,instance);  
        }  
  
        ret = servletMapping.get(clazzName);  
  
    } catch (ClassNotFoundException e) {  
        throw new RuntimeException(e);  
    } catch (InstantiationException e) {  
        throw new RuntimeException(e);  
    } catch (IllegalAccessException e) {  
        throw new RuntimeException(e);  
    }  
  
    return ret;  
}


@Override  
public Set<String> getAllRequestUri() {  
    Map<String, String> webServletComponents = getProvider().getWebServletComponents();  
    return webServletComponents.keySet();  
}
```

---
### 修改 `DefaultMimicTomcatChannelHandler`

将 `ComponentScanner` 作为成员变量传入进去

```java
public class DefaultMimicTomcatChannelHandler extends ChannelInboundHandlerAdapter {  
  
    private ComponentScanner scanner;  
    
    public DefaultMimicTomcatChannelHandler(ComponentScanner scannert) {  
        this.scanner = scanner;  
        
    }
```

---

### 此时 `Serlvet` 初始化的时机

此前我们是把路径传给 `ServletManager`，然后在对象初始化的时候，直接去扫描路径，然后把 `Servlet` 给初始化 并用一个 `Map` 管理起来

**那现在扫描工作交给了 `ComponentScanner` 之后， `Servlet` 初始化的时机其实是延后到了 `取这个特定的Servlet` 处理请求，那什么地方要去取这个 `Servlet`，是在 `Route` 分发算法中。**

```java
public interface RouteStrategy {  
    Servlet route(String uri);  
}
```

**只是之前这会去取的时候是已经实例化好的对象，而现在是在用到的时候才去实例化**

---


### 实现 `WebComponentScanner` 实现类

```java
public class WebComponentScanner{
	private List<String> webListenerComponents = new ArrayList<>();  
	private Map<String, String> webServletComponents = new HashMap<>();  
	private Map<String, Set<String>> webFilterComponents = new HashMap<>();
	@override
	public List<String> getWebListenerComponents() {  
	    return this.webListenerComponents;  
	}  
  
	@Override  
	public Map<String, String> getWebServletComponents() {  
	    return this.webServletComponents;  
	}  
	  
	@Override  
	public Map<String, Set<String>> getWebFilterComponents() {  
	    return this.webFilterComponents;  
	}

	private String[] scanPackages;  
	  
	public WebComponentScanner(String[] scanPackages) {  
	    this.scanPackages = scanPackages;  
	    scan();  
	}
	//....
}
```


`scan()` 方法

```java
private void scan() {  
    try {  
        for (String scanPackage : scanPackages) {  
            scanSingle(scanPackage);  
        }  
    } catch (IOException e) {  
        throw new RuntimeException(e);  
    } catch (URISyntaxException e) {  
        throw new RuntimeException(e);  
    } catch (ClassNotFoundException e) {  
        throw new RuntimeException(e);  
    } catch (InstantiationException e) {  
        throw new RuntimeException(e);  
    } catch (IllegalAccessException e) {  
        throw new RuntimeException(e);  
    }  
}
```

`scanSingle()`方法

```java
private void scanSingle(String scanPackage) throws IOException, URISyntaxException, ClassNotFoundException, InstantiationException, IllegalAccessException {  
    String scanPath = scanPackage.replaceAll("\\.", "/");  
    URL systemResources = ClassLoader.getSystemResource(scanPath);  
    URI resourceUri = systemResources.toURI();  
    File file = new File(resourceUri);  
    iterateScan(file, scanPackage);  
}
```

`iterateScan`方法是一个递归函数，**用来支持包里面嵌套包**,

![](https://s2.loli.net/2023/11/06/PyF1IOLo4N8eBuE.png)

**之所以要用递归，是因为要拼接路径**

在这个方法里，除了要处理 `Servlet`，还要同时处理 `Filter`， `Listener`

```java
private void iterateScan(File file, String scanPackage) throws ClassNotFoundException, InstantiationException, IllegalAccessException {  
    for (File listFile : file.listFiles()) {  
        if (listFile.isDirectory()) {  
	        //拼接下一级路径
            iterateScan(listFile, scanPackage + "." + listFile.getName());  
        } else {  
            String fileName = listFile.getName();  
            if (fileName.endsWith(".class")) {  
                //拼接全限定类名  
                Class<?> clazz = Class.forName(scanPackage + "." + fileName.split("\\.")[0]);  

				//处理三个注解
                WebServlet webServletAnno = clazz.getAnnotation(WebServlet.class);  
                WebFilter webFilterAnno = clazz.getAnnotation(WebFilter.class);  
                WebListener webListenerAnno = clazz.getAnnotation(WebListener.class);  
                //value放的是类名
                if (webServletAnno != null) {  
                    String[] uris = webServletAnno.value();  
                    for (String uri : uris) {  
                        webServletComponents.put(uri, clazz.getName());  
                    }  
                }  
                if (webFilterAnno != null) {  
                    String[] uris = webFilterAnno.value();  
                    for (String uri : uris) {  
                        Set<String> uriSet = webFilterComponents.getOrDefault(uri, new HashSet<>());  
                        uriSet.add(clazz.getName());  
                        webFilterComponents.put(uri,uriSet);  
                    }  
                }  
                if (webListenerAnno != null) {  
                    webListenerComponents.add(clazz.getName());  
                }  
            }  
        }  
    }  
}
```
### 定义`FilterManager`接口并实现`FilterManagerImpl`实现类

这里类似 `ServletManager`

```java
public interface FilterManager {
	//有可能是多个
    List<Filter> getSpecifedFilters(String uri);  
    Set<String> getAllFilterUri();  
}
```

```java
public class FilterManagerImpl implements FilterManager{  
    private ComponentScanner componentScanner;  
    private FilterManagerImpl(){}  
  
    private static class FilterManangerImplHolder{  
        static FilterManagerImpl instance = new FilterManagerImpl();  
    }  
  
    static FilterManager getInstance(ComponentScanner componentScanner){  
        FilterManagerImpl impl = FilterManangerImplHolder.instance;  
        impl.setComponentScanner(componentScanner);  
        return impl;  
    }  
  
  
  
    private Map<String,Filter> filterDepot = new HashMap<>();  
  
    private Filter getSpecifedFilter(String clazzName) {  
        Filter ret = null;  
        try {  
            if (!filterDepot.containsKey(clazzName)) {  
                Class<?> clazz = Class.forName(clazzName);  
                Filter instance = (Filter)clazz.newInstance();  
                filterDepot.put(clazzName,instance);  
            }  
            ret = filterDepot.get(clazzName);  
        } catch (ClassNotFoundException e) {  
            throw new RuntimeException(e);  
        } catch (InstantiationException e) {  
            throw new RuntimeException(e);  
        } catch (IllegalAccessException e) {  
            throw new RuntimeException(e);  
        }  
  
        return ret;  
    }  
  
    @Override  
    public List<Filter> getSpecifedFilters(String uri) {  
  
        List<Filter> ret = new ArrayList<>();  
        List<String> matchingFilterUri = FilterUtils.getMatchingFilterUri(uri,this.getAllFilterUri());  
  
        Map<String, Set<String>> webFilterComponents = componentScanner.getWebFilterComponents();  
  
        Optional<Set<String>> clazzNameSet = matchingFilterUri.stream()  
                .map(new Function<String, Set<String>>() {  
                    @Override  
                    public Set<String> apply(String s) {  
                        return webFilterComponents.get(s);  
                    }  
                })  
                .reduce(new BinaryOperator<Set<String>>() {  
                    @Override  
                    public Set<String> apply(Set<String> s1, Set<String> s2) {  
                        s1.addAll(s2);  
                        return s1;  
                    }  
                });  
  
  
        clazzNameSet.orElse(new HashSet<>()).forEach(clzName->{  
            ret.add(this.getSpecifedFilter(clzName));  
        });  
  
        return ret;  
    }  
  
    @Override  
    public Set<String> getAllFilterUri() {  
        return componentScanner.getWebFilterComponents().keySet();  
    }  
  
  
    public ComponentScanner getComponentScanner() {  
        return componentScanner;  
    }  
  
    public void setComponentScanner(ComponentScanner componentScanner) {  
        this.componentScanner = componentScanner;  
    }  
}
```

## 实现`Filter`的链式调用

### 引入`Chain of Responsibility`责任链模式

使用责任链，就需要像链表一样串起来，那么首先定义一个节点（结构体）

```java
public class FilterNode{
	Filter filter;
	FilterNode next;

	public boolean exec(MTRequest request, MTResponse response) throws UnsupportedEncodingException {  
	    return filter.doFilter(request,response);  
	}
	/////getter,setter
}
```

然后 用Java 封装的思想，我们用一个类去处理组装节点

![](https://s2.loli.net/2023/11/06/iQ3ym9rHYKpGOSg.png)

```java
public interface Chain {  
    void start(MTRequest request, MTResponse response);  
}

public interface FilterChain extends Chain{  
	//头插法
    void addFirst(List<Filter> filters);  
	//尾插法
    void addLast(List<Filter> filters);  
}

```


`FilterChainImpl`实现类，负责去组装 `Filter` 责任链，要注意的是，它最终的目的是 `Servlet`
所以我们需要持有一个 `targetServlet` 对象，在 `Filter` 走完后去调用这个 `Servlet`

```java
public class FilterChainImpl implements FilterChain {  
	//哨兵节点
    private FilterNode head = new FilterNode(); //soldier  
    private FilterNode tail;  
	//目标Servlet  
    private Servlet targetServlet;  
  
    private FilterChainImpl(Servlet targetServlet) {  
        this.targetServlet = targetServlet;  
        tail = head;  
    }  
  
    public static FilterChain createFilterChain(Servlet targetServlet,List<Filter> filters){  
        FilterChainImpl filterChain = new FilterChainImpl(targetServlet);  
        filterChain.addLast(filters);  
        return filterChain;  
    }  
  
    @Override  
    public void addFirst(List<Filter> filters) {  
        FilterNode pre = head.getNext();  
        for (Filter filter : filters) {  
            FilterNode filterNode = new FilterNode();  
            filterNode.setFilter(filter);  
            filterNode.setNext(pre);  
            pre = filterNode;  
        }  
  
        head.setNext(pre);  
    }  
  
    @Override  
    public void addLast(List<Filter> filters) {  
        for (Filter filter : filters) {  
            FilterNode filterNode = new FilterNode();  
            filterNode.setFilter(filter);  
  
            tail.setNext(filterNode);  
            tail = filterNode;  
        }  
  
    }  
	//启动责任链
    @Override  
    public void start(MTRequest request, MTResponse response) {  
  
        FilterNode traveler = head.getNext();  
        try {  
            while (traveler != null && traveler.exec(request, response)) {  
                traveler=traveler.next;  
            }  
			//最后去调用 servlet	  
            targetServlet.service(request,response);  
  
        } catch (UnsupportedEncodingException e) {  
            throw new RuntimeException(e);  
        }  
  
  
    }  
}
```

这里实现的启动 责任链 并不是 `Tomcat` 中的实现模式，

从方法栈角度来看，这里是来一个方法，执行完，然后出栈，执行下一个。

而`Tomcat` 中 

```java
@Override  
public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {  
	  
	System.out.println("filter before"); 
    
    chain.doFilter(request, response);  
  
    System.out.println("filter after");
```

他是 以 `chain.doFilter(request, response);  `  请求过来执行这句代码上方的代码
请求返回的时候去执行这句代码下方的代码

从方法栈角度来看，方法栈是没有出栈的，类似递归，最后递归回来。

todo 这里迭代修改实现模式

---
### Filter的匹配算法

这里用了一个 工具类，   todo 策略模式改造

请求的路径： `/hello/a/b`  
目前有的Filter
```
/hello/a/b/*  
/hello/a/b  
/hello/a/*  
/hello/b  
/*
```

那么只时候要执行，`/hello/a/b/*` ，`/hello/a/b`，`/hello/a/* `，`/*`

```java
public class FilterUtils {  
    private FilterUtils(){}  
	public static List<String> getMatchingFilterUri(String uri, Set<String> allFilterUri){  
  
        List<String> ret = new ArrayList<>();  
        String matcher = uri;  
        /*  
		uri 的路径递减进行 Filter 匹配  
		/hello/a/b -> /hello/a/b/* ? , /hello/a/b ?  
		/hello/a   -> /hello/a/* ?, /hello/a ?  
		/hello     -> /hello/* ?, /hello ?  
		/          -> /* ?   
		 */
        while(!"".equals(matcher)){  
            if(allFilterUri.contains(matcher+"/*")){  
                ret.add(matcher+"/*");  
            }  
            if(allFilterUri.contains(matcher)){  
                ret.add(matcher);  
            }  
            matcher = matcher.substring(0,matcher.lastIndexOf("/"));  
        }  
  
        if(allFilterUri.contains("/*")){  
            ret.add("/*");  
        }  
        return ret;  
    }  
}
```


## 测试Filter模块功能

```java
@WebFilter("/*")  
public class FirstFilter implements Filter {  
  
    @Override  
    public boolean doFilter(MTRequest request, MTResponse response) throws UnsupportedEncodingException {  
        response.write("pass filter /*");  
        return true;  
    }  
}
```

编写多个 `Filter`

![](https://s2.loli.net/2023/11/07/dyheO3H9VDPAtfq.png)


这时候 发现报错

![](https://s2.loli.net/2023/11/07/z7HWntUwQmNSy6A.png)


这个问题是由于 我们自定义 `Filter ` 方法 `doFilter` 中的 `response.write("pass filter /*");`

造成的，因为 `response.write` 方法出现问题

前面的实现在 `write` 方法里面 是会去生成一个 `HTTP` 响应体，然后通过 通道写回，此时浏览器就收到了这个响应体，那么默认此次 `HTTP` 会话是结束了。所以后面 在执行 `write` 方法的话，就会报这个错误

todo

这里暂时的解决方法是，先 默认在 `Servlet` 中 要返回的信息是最终要返回的信息，
然后在 `Filter` 中 如果写信息，那就先拼接着。最终在 `Servlet` 中调用 `writeAndFlush`

```java
public class HttpMTResponse implements MTResponse{  
    private ChannelHandlerContext ctx;  
  
    public HttpMTResponse(ChannelHandlerContext ctx) {  
        this.ctx = ctx;  
    }  
  
  
    private StringBuilder contents = new StringBuilder();  
  
    @Override  
    public void write(String content)  {  
        contents.append(content).append(System.lineSeparator());  
    }  
  
    @Override  
    public void writeAndFlush(String content) throws UnsupportedEncodingException {  
        this.write(content);  
        DefaultFullHttpResponse response =  
                new DefaultFullHttpResponse(  
                        HttpVersion.HTTP_1_1,  
                        HttpResponseStatus.OK,  
                        Unpooled.copiedBuffer(contents.toString().getBytes("UTF-8"))  
                );  
  
        HttpHeaders headers = response.headers();  
        headers.set(HttpHeaderNames.CONTENT_TYPE,"text/plain;charset=utf-8");  
        headers.set(HttpHeaderNames.CONTENT_LENGTH,response.content().readableBytes());  
  
        ctx.writeAndFlush(response);  
    }  
}
```

---

![](https://s2.loli.net/2023/11/07/VKFAEHmjDwb4Scf.png)


![](https://s2.loli.net/2023/11/07/R1647QzMGLdvnUE.png)

## 此时的时序图

![](https://s2.loli.net/2023/11/07/keUgIpHJv53YixK.png)


# 实现Listener功能

[模拟这些Listener](https://docs.oracle.com/javaee/7/tutorial/servlets002.htm#BNAFI)

![](https://s2.loli.net/2023/11/07/xuiQKzRZVSgwdlb.png)

Listener 理论部分，待补充
## 统一Listener的行为

### 定义三类六种Listener

#### Web Context Listener

```java
public interface ServletContextListener {  
    void contextInitialized(ServletContextEvent sce);  
}

public interface ServletContextAttributeListener{  
    void attributeAdded(ServletContextAttributeEvent scae);  
}

```

暂时只实现 监听 在 `ServletContext` 初始化后，以及往 `ServletContext` 中添加元素时  去执行相应的逻辑


#### Request Listener

```java
public interface ServletRequestListener {  
    void requestInitialized();  
}

public interface ServletRequestAttributeListener {  
    void requestAttributeAdded(ServletRequestAttributeEvent srae);  
}

```

跟上面类似


#### Session Listener

待补充


### 定义Listener对应的Event事件


#### Web Context Event

Event 包含了触发了 上面事件发生时机时的上下文，可以提供给开发者。

`ServletContextEvent` 就简单的 给个 `ServletContext` 本身

```java
public class ServletContextEvent {  
    private Object source;
	////getter ,setter
}
```

`ServletContextAttributeEvent` 包含添加元素的 键值对

```java
public class ServletContextAttributeEvent {  
    private String key;  
    private Object value;
    
	////getter , setter
}
```

#### Request Event

待补充


#### Session Event

待补充

## 管理用户定义的Listener

### 定义@WebListener注解

因为前面有了 `ComponentScanner` ，所以这里我们定义一个注解，然后 `ComponentScanner` 就会帮我们扫描路径下面的 所有 `Listener` 

```java
@Retention(RetentionPolicy.RUNTIME)  
@Target(ElementType.TYPE)  
public @interface WebListener {  
}
```

### 重写ComponentProvider接口使其支持Listener

```java
//...获取Class文件
WebListener webListenerAnno = clazz.getAnnotation(WebListener.class);
//...
if (webListenerAnno != null) {  
    webListenerComponents.add(clazz.getName());  
}
```


## 引入观察者模式实现通知者 `Notifier` 角色

观察者模式，就是比如说 A要监听B的一个动静，A就在B处设置一个岗哨，B触发了这个动作，那么这个岗哨就去通知A

代码层面上看，就是A在B处设置一个回调函数，这里就是上面的 `xxxListener` 接口方法，只不过在Java中 B 处 肯定是个类，然后B触发了动作后 去调用 这些个接口方法。

然后这里有好多个 `Listener` ，大家都有通知的需求，那么可以抽象出来一个 `Notifier` 的角色

让这个角色去做统一的 通知动作
### Notifier 接口定义
因为有好多种 `Listener` 类型，所以需要传入一个 类型参数
```java
public interface Notifier {  
    void notifyListeners(Class<?> listener ,Event event);  
}
```

### Notifier 实现类

主要的点就是

```java
public class NotifierImpl implements Notifier{  
  
    //web context  
    private List<ServletContextListener> servletContextListenersList;  
    private List<ServletContextAttributeListener> servletContextAttributeListenerList;  
  
    //request  
    private List<ServletRequestAttributeListener> servletRequestAttributeListenerList;  
  
    //todo 添加其他的 listener  
  
    public NotifierImpl(List<String> webListeners) {  
        init(webListeners);  
    }  
  
    private void init(List<String> webListeners) {  
  
        webListeners.forEach(listenerClazzName->{  
            try {  
                Class<?> clazz = Class.forName(listenerClazzName);  
                //web context  
                if (ServletContextListener.class.isAssignableFrom(clazz)) {  
                    getServletContextListenersList()  
                            .add((ServletContextListener) clazz.newInstance());  
                }  
                if(ServletContextAttributeListener.class.isAssignableFrom(clazz)){  
                    getServletContextAttributeListenerList()  
                            .add((ServletContextAttributeListener) clazz.newInstance());  
                }  
  
                // request  
                if(ServletRequestAttributeListener.class.isAssignableFrom(clazz)){  
                    getServletRequestAttributeListenerList()  
                            .add((ServletRequestAttributeListener) clazz.newInstance());  
                }  
  
                // session  
                // todo 增加其他类型的 Listener  
  
  
            } catch (ClassNotFoundException e) {  
                throw new RuntimeException(e);  
            } catch (InstantiationException e) {  
                throw new RuntimeException(e);  
            } catch (IllegalAccessException e) {  
                throw new RuntimeException(e);  
            }  
  
  
        });  
    }  
  
    @Override  
    public void notifyListeners(Class<?> listener, Event event) {  
        if(listener== ServletRequestAttributeListener.class){  
            notifyServletRequestAttributeListeners(event);  
        }  
        if(listener == ServletContextAttributeListener.class){  
            notifyServletContextAttributeListeners(event);  
        }  
        if(listener == ServletContextListener.class){  
            notifyServletContextListeners(event);  
        }  
        
  
    }  
  
    private void notifyServletContextListeners(Event event) {  
        new Thread(new Runnable() {  
            @Override  
            public void run() {  
                getServletContextListenersList()  
                        .forEach(listener -> {  
                            listener.contextInitialized((ServletContextEvent) event);  
                        });  
            }  
        }).start();  
  
    }  
  
    private void notifyServletContextAttributeListeners(Event event) {  
        new Thread(new Runnable() {  
            @Override  
            public void run() {  
                getServletContextAttributeListenerList().forEach(listener->{  
                    listener.attributeAdded((ServletContextAttributeEvent) event);  
                });  
            }  
        }).start();  
    }  
  
    private void notifyServletRequestAttributeListeners(Event event) {  
        new Thread(new Runnable() {  
            @Override  
            public void run() {  
                getServletRequestAttributeListenerList().forEach(listener->{  
                    listener.requestAttributeAdded((ServletRequestAttributeEvent) event);  
                });  
            }  
        }).start();  
    }  
  
  
  
  
    ////getter,setter  
  
  
    public List<ServletContextAttributeListener> getServletContextAttributeListenerList() {  
        if(servletContextAttributeListenerList == null){  
            servletContextAttributeListenerList = new ArrayList<>();  
        }  
        return servletContextAttributeListenerList;  
    }  
  
    public List<ServletContextListener> getServletContextListenersList() {  
        if(servletContextListenersList == null){  
            servletRequestAttributeListenerList = new ArrayList<>();  
        }  
        return servletContextListenersList;  
    }  
  
    public List<ServletRequestAttributeListener> getServletRequestAttributeListenerList() {  
        if(servletRequestAttributeListenerList == null){  
            servletRequestAttributeListenerList = new ArrayList<>();  
        }  
        return servletRequestAttributeListenerList;  
    }  
  
}
```

## 实现Web Context Listener功能

为了实现 `Web Context Listener` 功能，我们需要一个 `ServletContext`

### 什么是 `ServletContext`

> Defines a set of methods that a servlet uses to communicate with its servlet container, for example, to get the MIME type of a file, dispatch requests, or write to a log file.

一个 web 应用 全局只有一个 `ServletContext`

### 实现 `ServletContext` 接口

```java
public interface ServletContext {  
  
    /**  
     * 设置一个属性  
     * @param name  
     * @param obj  
     */  
    <T> void setAttribute(String name, T obj);  
  
    /**  
     * 取一个属性  
     * @param name  
     * @return  
     */     
    Object getAttribute(String name);  

   
}
```

暂时先定义这些方法


### 实现 `ApplicationContext`

实现类其实就是需要用一个 `Map` 去保存这个属性的键值对
而且他是一个单例

```java
public class ApplicationContext implements ServletContext {  

    //////--------  
    private ApplicationContext() {  
    }  
  
    private static class ApplicationContextHolder {  
        static ApplicationContext instance = new ApplicationContext();  
    }  
  
    public static ServletContext getInstance() {  
        return ApplicationContextHolder.instance;  
    }


	private Map<String, Object> attributeDepot;  

	@Override  
	public <T> void setAttribute(String name, T obj) {  
	    this.getAttributeDepot().put(name, obj);  
	    ServletContextAttributeEvent event = new ServletContextAttributeEvent();  
	    event.setName(name);  
	    event.setValue(obj);  
	    this.notifyContextAttributeListeners(event);  
	}  
	  
	@Override  
	public Object getAttribute(String name) {  
	    return this.getAttributeDepot().get(name);  
	}
	//....
}
	
```


### 触发 `ServletContextListener` 的时机

`ServletContextListener` 接口定义的行为是在 `Context` 初始化完成的时候，如果用户实现了一个 `Listener` 监听到这个事件，就会去执行

那这样，其实我们在 `Context` 中维护一个 `Listener`的 `List`，开发者可以将自己的实现的 `Listener`注册到 `List` 中，然后在 `Context` 的构造方法完成后，遍历调用 `List` 中所有 `Listener`

那么这个时机，自然是在这个 `ApplicationContext` 实例化的时候去 通知
那就是在单例初始化的时候

```java
public class ApplicationContext implements ServletRegisterContext {  
    //////--------  
    private ApplicationContext() {  
    }  
  
    private static ApplicationContext instance;  
    
    public static ServletContext getInstance(Notifier notifier) {  
        if(instance == null){  
            instance = new ApplicationContext();  
            instance.setNotifiler(notifier);  
            ServletContextEvent sce = new ServletContextEvent();  
            sce.setSource(instance);  
            sce.setName("servletcontext");  
            //触发通知  
            notifier.notifyListeners(ServletContextListener.class,sce);  
  
        }  
        return instance;  
    }
```


**触发通知，但是放在这里通知其实不合理 ,因为可以有其他的 ServletContext 实现  
所以还是放在工厂里面更好感觉。**

### 触发 `ServletContextAttributeListener` 的时机

不用多说，自然是 调用  `setAttribute` 的时候
```java
@Override  
public <T> void setAttribute(String name, T obj) {  
    this.getAttributeDepot().put(name, obj);  
    ServletContextAttributeEvent event = new ServletContextAttributeEvent();  
    event.setName(name);  
    event.setValue(obj);  
	//触发通知
    getNotifiler().notifyListeners(ServletContextAttributeListener.class,event);  
}
```


## 实现 Request Listener 功能

### 实现 `ServletRequestListener` 功能

 暂时在`ServletRequestListener`定义的是初始化时候的回调方法，

那么 一个请求的 初始化是什么时候？

**那么在我们 web框架里面，先暂时定为通过了 `HTTP` 解码后 定义为一个请求的初始化开始**

在 Netty 中添加一个Handler来表示初始化时机

```java
public class MimicHttpInBoundHandler extends ChannelInboundHandlerAdapter {
	private ServletContext servletContext;  
	  
	public MimicHttpInBoundHandler(ServletContext servletContext) {  
	    this.servletContext = servletContext;  
	}
	
		@Override  
	public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {  
	    HttpRequest req  = (HttpRequest) msg;  
	  
	    HttpMTRequest request = HttpRequestProxyFactory.createProxy(req,servletContext).createRequest();  
	    Map<String,String> parameters = new HashMap<>();  
	  
	    this.parseParameters(req,parameters);  
	    request.setParametersDepot(parameters);  
	  
	    ServletRequestEvent servletRequestEvent = new ServletRequestEvent();  
	    //todo set属性  
	  
	    this.notifyRequestListener(servletRequestEvent);  
	  
	    super.channelRead(ctx, request);  
	}


	private void notifyRequestListener(ServletRequestEvent sre) {  
	    Notifier notifier = (Notifier) servletContext.getAttribute("notifier");  
	    notifier.notifyListeners(ServletRequestListener.class,sre);  
	}
```

### 实现ServletRequestAttributeListener功能

#### 添加 `MTRequest` 接口方法 以支持属性的添加

```java
public interface MTRequest extends HttpRequest {  
    ServletContext getServletContext();  
    public Object getAttribute(String name);  
  
    public void setAttribute(String name, Object obj);  
  
  
    Map<String,String> getParameters();  
    String getParameter(String name);  
}
```

因为我们的 请求在  `MimicHttpInBoundHandler` 进行加工处理，所以在这里，我们将请求，如果带参数的话，将它处理好
```java
private void parseParameters(HttpRequest req, Map<String, String> parameters) {  
    String uri = req.uri();  
    // 需要支持没有参数  
    if(!uri.contains("?")) return;  
  
  
    String parametersPart = uri.split("\\?")[1];  
    // name=cy&password=123456  
  
    String[] paramParts = parametersPart.split("&");  
  
    Arrays.stream(paramParts).forEach(pairParam->{  
        String[] ps = pairParam.split("=");  
        parameters.put(ps[0],ps[1]);  
    });  
}
```

在 `HttpMTRequest` 中
```java
private Map<String,Object> attributeDepot = new HashMap<>();  
  
public Object getAttribute(String name){  
    return attributeDepot.get(name);  
}  
  
  
public void setAttribute(String name, Object obj){  
    attributeDepot.put(name,obj);  
    ServletRequestAttributeEvent srae = new ServletRequestAttributeEvent(name, obj);  
    context.getNotifiler().notifyListeners(ServletRequestAttributeListener.class,srae);  
}
```

#### 此时反射在这里的副作用

我们的 `HttpMTRequest` 是通过代理实现的，而之前是会将所有的方法代理给 `Netty` 的 `HttpRequest`
在没有增加自定义方法之前是没有问题的。

但是 因为我们给 `MTRequest` 接口 增加了方法，此时如果再代理给  `Netty` 的 `HttpRequest` 是不行的，
因为他没有这个方法

所以要修改一下，怎么办？

其实就看调用的方法是不是 `HttpRequest` 中的，如果是，那么就转调，如果不是，那么就调用原来的方法

```java
public HttpMTRequest createRequest() {  
    Enhancer enhancer = new Enhancer();  
    enhancer.setSuperclass(HttpMTRequest.class);  
    enhancer.setInterfaces(new Class[]{MTRequest.class});  
    enhancer.setCallback(new MethodInterceptor() {  
        @Override  
        public Object intercept(Object obj, Method method, Object[] args, MethodProxy proxy) throws Throwable {  
            Object result = null;  
            try {  
                Method method0 = httpRequest.getClass().getMethod(method.getName(), method.getParameterTypes());  
                method0.setAccessible(true);  
                result = method0.invoke(httpRequest, args);  
            }catch (NoSuchMethodException e){  
	            //如果不是 HttpRequest 中的方法，那么就是自己定义的方法  
				//此时就 调用 原来的方法就可以了
                result = proxy.invokeSuper(obj,args);  
            }  
  
            return result;  
        }  
    });  
  
    //调用有参构造函数  
    return (HttpMTRequest) enhancer.create(new Class[]{ServletContext.class},new Object[]{servletContext});  
}
```

## 实现Session Listener功能 - TODO

### 实现Session接口以及MTSession实现类

todo

#### 设置cookie
todo
#### 定时任务去检测Session是否过期
todo
### 实现HttpSessionListener功能
todo
#### Session的创建时机和销毁时机
todo
### 实现HttpSessionAttributeListener功能
todo
## 测试Listener模块功能

### Web Context Listener的测试

### Session Listener的测试

### Request Listener的测试